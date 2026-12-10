use std::cmp::Ordering;
use std::panic::{AssertUnwindSafe, catch_unwind};

use repark_connector_api::{Context, RelationName, TableDescription};
use repark_plan_logical::{ColumnId, Expr, Lambda, Plan, ProjectItem, SortKey, Statement};
use repark_testkit::catalog_lookup::{MemoryCatalog, Style, iceberg_metadata};
use repark_types::{DataType, Field, Scalar, Schema};

use crate::support::{World, bind, every_function, fixture, is_not_yet};

#[derive(Clone, Debug, PartialEq, PartialOrd)]
enum Value {
    Null,
    Bool(bool),
    Int(i64),
    Text(String),
    List(Vec<Value>),
    Map(Vec<(Value, Value)>),
}

type Row = Vec<(ColumnId, Value)>;
type Named = Vec<(&'static str, Value)>;

fn ints(values: &[Option<i64>]) -> Value {
    Value::List(
        values
            .iter()
            .map(|value| value.map_or(Value::Null, Value::Int))
            .collect(),
    )
}

fn pairs(values: &[(&str, Option<i64>)]) -> Value {
    Value::Map(
        values
            .iter()
            .map(|(key, value)| {
                (
                    Value::Text((*key).to_string()),
                    value.map_or(Value::Null, Value::Int),
                )
            })
            .collect(),
    )
}

fn text(value: &str) -> Value {
    Value::Text(value.to_string())
}

fn input() -> Vec<Named> {
    vec![
        vec![
            ("id", Value::Int(1)),
            ("a", ints(&[Some(1), Some(2), Some(3)])),
            ("b", ints(&[Some(10), Some(20)])),
            ("m", pairs(&[("a", Some(1)), ("b", Some(2))])),
            ("n", pairs(&[("a", Some(10)), ("c", Some(3))])),
            ("s", text("x")),
            ("k", Value::Int(1)),
        ],
        vec![
            ("id", Value::Int(2)),
            ("a", ints(&[Some(4), None])),
            ("b", ints(&[None])),
            ("m", pairs(&[("c", None)])),
            ("n", pairs(&[])),
            ("s", Value::Null),
            ("k", Value::Int(2)),
        ],
        vec![
            ("id", Value::Int(3)),
            ("a", Value::Null),
            ("b", ints(&[])),
            ("m", Value::Null),
            ("n", Value::Null),
            ("s", text("y")),
            ("k", Value::Null),
        ],
        vec![
            ("id", Value::Int(4)),
            ("a", ints(&[])),
            ("b", ints(&[Some(5), Some(6), Some(7)])),
            ("m", pairs(&[])),
            ("n", pairs(&[("z", Some(1))])),
            ("s", text("z")),
            ("k", Value::Int(0)),
        ],
    ]
}

fn table() -> World {
    let mut catalog = MemoryCatalog::new();
    catalog.catalog("spark_catalog", Style::Session, &[&["default"]]);
    catalog.catalog("ice", Style::Iceberg, &[&["ns"]]);
    let field = |name: &str, data_type: DataType| Field::new(name, data_type, true);
    let ints = DataType::array(DataType::Integer, true);
    let map = DataType::map(DataType::string(), DataType::Integer, true);
    let schema = Schema::new(vec![
        field("id", DataType::Integer),
        field("a", ints.clone()),
        field("b", ints),
        field("m", map.clone()),
        field("n", map),
        field("s", DataType::string()),
        field("k", DataType::Integer),
    ]);
    let mut table =
        TableDescription::new(RelationName::named("ice", &["ns"], "h"), "uuid-h", schema);
    table.metadata = Schema::new(iceberg_metadata());
    catalog.table(table, 0).unwrap();
    World {
        catalog,
        context: Context::spark(&["ice"]),
    }
}

fn get(row: &[(ColumnId, Value)], id: ColumnId) -> Value {
    row.iter()
        .find(|(at, _)| *at == id)
        .map_or_else(|| panic!("no column {id:?}"), |(_, value)| value.clone())
}

fn scalar(value: &Scalar) -> Value {
    match value {
        Scalar::Null(_) => Value::Null,
        Scalar::Boolean(flag) => Value::Bool(*flag),
        Scalar::Integer(number) => Value::Int(i64::from(*number)),
        Scalar::Long(number) => Value::Int(*number),
        Scalar::String(text, _) => Value::Text(text.clone()),
        other => panic!("no literal {other:?} in a lambda cell"),
    }
}

fn logic(values: &[Value], wins: bool) -> Value {
    if values.contains(&Value::Bool(wins)) {
        Value::Bool(wins)
    } else if values.contains(&Value::Null) {
        Value::Null
    } else {
        Value::Bool(!wins)
    }
}

fn call(name: &str, values: Vec<Value>) -> Value {
    match (name, values.as_slice()) {
        ("array", _) => Value::List(values),
        ("isnull", [value]) => Value::Bool(*value == Value::Null),
        ("isnotnull", [value]) => Value::Bool(*value != Value::Null),
        ("coalesce", _) => values
            .iter()
            .find(|value| **value != Value::Null)
            .cloned()
            .unwrap_or(Value::Null),
        (_, [Value::Null] | [Value::Null, _] | [_, Value::Null]) => Value::Null,
        ("+", [Value::Int(left), Value::Int(right)]) => Value::Int(left + right),
        ("-", [Value::Int(left), Value::Int(right)]) => Value::Int(left - right),
        ("*", [Value::Int(left), Value::Int(right)]) => Value::Int(left * right),
        ("=" | "==", [left, right]) => Value::Bool(left == right),
        (">", [left, right]) => Value::Bool(left > right),
        ("<", [left, right]) => Value::Bool(left < right),
        ("upper", [Value::Text(text)]) => Value::Text(text.to_uppercase()),
        ("size", [Value::List(items)]) => Value::Int(i64::try_from(items.len()).unwrap()),
        _ => panic!("no evaluation for {name} over {values:?}"),
    }
}

fn higher(name: &str, arguments: &[Expr], row: &Row, scope: &[(ColumnId, Value)]) -> Value {
    let [array, Expr::Lambda(Lambda { parameters, body })] = arguments else {
        panic!("{name} without a lambda");
    };
    let Value::List(items) = eval(array, row, scope) else {
        return Value::Null;
    };
    let mut answers = Vec::with_capacity(items.len());
    for (at, item) in items.iter().enumerate() {
        let mut inner = scope.to_vec();
        inner.push((parameters[0].id, item.clone()));
        if let Some(index) = parameters.get(1) {
            inner.push((index.id, Value::Int(i64::try_from(at).unwrap())));
        }
        answers.push(eval(body, row, &inner));
    }
    match name {
        "transform" => Value::List(answers),
        "filter" => Value::List(
            items
                .into_iter()
                .zip(answers)
                .filter(|(_, kept)| *kept == Value::Bool(true))
                .map(|(item, _)| item)
                .collect(),
        ),
        "exists" => logic(&answers, true),
        "forall" => logic(&answers, false),
        other => panic!("no evaluation for the higher-order function {other}"),
    }
}

fn eval(expr: &Expr, row: &Row, scope: &[(ColumnId, Value)]) -> Value {
    match expr {
        Expr::Column(found) => get(row, found.id),
        Expr::Variable(found) => get(scope, found.id),
        Expr::Literal(value) => scalar(value),
        Expr::Cast(cast) => eval(&cast.input, row, scope),
        Expr::Call(found) => {
            let name = found.signature.id().name();
            if matches!(name, "transform" | "filter" | "exists" | "forall") {
                return higher(name, &found.arguments, row, scope);
            }
            let values = found
                .arguments
                .iter()
                .map(|argument| eval(argument, row, scope))
                .collect();
            call(name, values)
        }
        Expr::Case(case) => case
            .branches
            .iter()
            .find(|branch| eval(&branch.condition, row, scope) == Value::Bool(true))
            .map_or_else(
                || {
                    case.otherwise
                        .as_ref()
                        .map_or(Value::Null, |other| eval(other, row, scope))
                },
                |branch| eval(&branch.value, row, scope),
            ),
        Expr::Outer(_)
        | Expr::Field(_)
        | Expr::Element(_)
        | Expr::Lambda(_)
        | Expr::Subquery(_) => panic!("no evaluation for this expression kind"),
    }
}

fn ordered(keys: &[SortKey], left: &Row, right: &Row) -> Ordering {
    for key in keys {
        let found = match (eval(&key.value, left, &[]), eval(&key.value, right, &[])) {
            (Value::Null, Value::Null) => Ordering::Equal,
            (Value::Null, _) => Ordering::Less,
            (_, Value::Null) => Ordering::Greater,
            (one, other) => one.partial_cmp(&other).unwrap_or(Ordering::Equal),
        };
        if found != Ordering::Equal {
            return if key.ascending {
                found
            } else {
                found.reverse()
            };
        }
    }
    Ordering::Equal
}

fn run(plan: &Plan) -> Vec<Row> {
    match plan {
        Plan::Scan(scan) => input()
            .iter()
            .map(|values| {
                scan.columns
                    .iter()
                    .map(|column| {
                        let value = values
                            .iter()
                            .find(|(name, _)| *name == column.column.label)
                            .map_or(Value::Null, |(_, value)| value.clone());
                        (column.column.id, value)
                    })
                    .collect()
            })
            .collect(),
        Plan::Values(values) => values
            .rows
            .iter()
            .map(|row| {
                values
                    .columns
                    .iter()
                    .zip(row)
                    .map(|(column, value)| (column.id, eval(value, &Vec::new(), &[])))
                    .collect()
            })
            .collect(),
        Plan::Project(node) => run(&node.input)
            .iter()
            .map(|row| {
                node.items
                    .iter()
                    .map(|item| match item {
                        ProjectItem::Keep(kept) => (kept.id, get(row, kept.id)),
                        ProjectItem::Define(definition) => {
                            (definition.column.id, eval(&definition.value, row, &[]))
                        }
                    })
                    .collect()
            })
            .collect(),
        Plan::Filter(node) => run(&node.input)
            .into_iter()
            .filter(|row| eval(&node.condition, row, &[]) == Value::Bool(true))
            .collect(),
        Plan::Sort(node) => {
            let mut rows = run(&node.input);
            rows.sort_by(|left, right| ordered(&node.keys, left, right));
            rows
        }
        Plan::Limit(_)
        | Plan::Aggregate(_)
        | Plan::Join(_)
        | Plan::DependentJoin(_)
        | Plan::Window(_)
        | Plan::Generate(_)
        | Plan::SetOperation(_) => panic!("no evaluation for this plan node"),
    }
}

fn shown(value: &Value) -> String {
    match value {
        Value::Null => "None".to_string(),
        Value::Bool(true) => "True".to_string(),
        Value::Bool(false) => "False".to_string(),
        Value::Int(number) => number.to_string(),
        Value::Text(text) => format!("'{text}'"),
        Value::List(items) => format!(
            "[{}]",
            items.iter().map(shown).collect::<Vec<_>>().join(", ")
        ),
        Value::Map(entries) => format!(
            "{{{}}}",
            entries
                .iter()
                .map(|(key, value)| format!("{}: {}", shown(key), shown(value)))
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

fn typed(data_type: &DataType, nullable: bool) -> String {
    let text = match data_type {
        DataType::Null => "void".to_string(),
        DataType::Boolean => "boolean".to_string(),
        DataType::Integer => "int".to_string(),
        DataType::Long => "bigint".to_string(),
        DataType::Double => "double".to_string(),
        DataType::String(_) => "string".to_string(),
        DataType::Array {
            element,
            contains_null,
        } => format!("array<{}>", typed(element, *contains_null)),
        DataType::Map {
            key,
            value,
            value_contains_null,
        } => format!(
            "map<{},{}>",
            typed(key, false),
            typed(value, *value_contains_null)
        ),
        other => format!("{other:?}"),
    };
    if nullable {
        text
    } else {
        format!("{text} not null")
    }
}

fn answer(statement: &Statement, sorted: bool) -> (String, String, String) {
    let Statement::Query(query) = statement else {
        panic!("not a query");
    };
    let output = statement.output();
    let names: Vec<&str> = output.iter().map(|column| column.name).collect();
    let types: Vec<String> = output
        .iter()
        .map(|column| typed(column.column.data_type, column.column.nullable))
        .collect();
    let rows = catch_unwind(AssertUnwindSafe(|| {
        let mut rows: Vec<String> = run(&query.input)
            .iter()
            .map(|row| {
                let values: Vec<String> = output
                    .iter()
                    .map(|column| shown(&get(row, column.column.id)))
                    .collect();
                if values.len() == 1 {
                    format!("({},)", values[0])
                } else {
                    format!("({})", values.join(", "))
                }
            })
            .collect();
        if !sorted {
            rows.sort();
        }
        format!("[{}]", rows.join(", "))
    }))
    .unwrap_or_else(|_| "a plan the test cannot evaluate".to_string());
    (names.join("|"), types.join("|"), rows)
}

fn refusal_differs(
    error: &repark_error::Error,
    condition: &str,
    parameters: &str,
) -> Option<String> {
    if error.condition().name() != condition {
        return Some(format!("{} where {condition}", error.condition().name()));
    }
    parameters
        .split(" ;; ")
        .filter(|pair| *pair != "-")
        .find_map(|pair| {
            let (name, value) = pair.split_once('=').unwrap();
            let found = error.parameter(name);
            (found != Some(value)).then(|| format!("{name} {found:?} where {value}"))
        })
}

fn checked(prefixes: &[char], expected_rows: bool) -> Vec<String> {
    let lookup = every_function();
    let world = table();
    let cells = std::fs::read_to_string(fixture("lambdas.rows.tsv")).unwrap();
    let mut wrong = Vec::new();
    let mut seen = 0;
    for line in cells.lines() {
        let [cell, text, spark, names, types, parameters, wanted] =
            line.split('\t').collect::<Vec<_>>()[..]
        else {
            panic!("{line}");
        };
        if !prefixes.iter().any(|prefix| cell.starts_with(*prefix))
            || (wanted == "rows") != expected_rows
        {
            continue;
        }
        seen += 1;
        let found = match (bind(&world, text, false, &lookup), wanted) {
            (Ok(statement), "rows") => {
                let mine = answer(&statement, text.contains("ORDER BY"));
                let spark = (names.to_string(), types.to_string(), spark.to_string());
                (mine != spark).then(|| format!("{mine:?} where {spark:?}"))
            }
            (Ok(statement), "binds") => {
                let (mine_names, mine_types, _) = answer(&statement, false);
                (mine_names != names || mine_types != types)
                    .then(|| format!("{mine_names} {mine_types} where {names} {types}"))
            }
            (Ok(_), _) => Some(format!("binds where {wanted}")),
            (Err(error), _) if is_not_yet(&error) => {
                let construct = error.parameter("construct").unwrap_or_default();
                (construct != wanted).then(|| format!("not yet: {construct} where {wanted}"))
            }
            (Err(error), "spark") => {
                refusal_differs(&error, spark.trim_start_matches("ERROR "), parameters)
            }
            (Err(error), _) => Some(format!("{} where {wanted}", error.condition().name())),
        };
        if let Some(found) = found {
            wrong.push(format!("{cell} {text}: {found}"));
        }
    }
    assert!(seen > 0, "no cell for {prefixes:?}");
    wrong
}

#[test]
fn a_transform_lambda_binds_to_sparks_names_types_and_rows() {
    let wrong = checked(&['T', 'Q'], true);
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn a_filter_exists_or_forall_lambda_binds_to_sparks_names_types_and_rows() {
    let wrong = checked(&['F', 'E'], true);
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn a_lambda_spark_refuses_gives_sparks_condition_or_falls_back_by_name() {
    let wrong = checked(&['T', 'F', 'E', 'Q', 'A'], false);
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn a_lambda_for_a_function_not_reached_falls_back_by_name() {
    let wrong = checked(&['G', 'Z', 'M', 'S'], false);
    assert!(wrong.is_empty(), "{wrong:#?}");
}
