use std::cmp::Ordering;
use std::panic::{AssertUnwindSafe, catch_unwind};

use repark_plan_logical::{
    Aggregate, AggregateDef, ColumnId, Expr, Grouping, Plan, ProjectItem, SortKey, Statement,
};
use repark_types::Scalar;

use crate::aggregated::left_out;
use crate::support::{bind, every_function, fixture, is_not_yet, world};

const NAMES: [&str; 3] = ["id", "k", "v"];
const INPUT: [[Option<i64>; 3]; 5] = [
    [Some(10), Some(1), Some(2)],
    [Some(20), Some(2), Some(1)],
    [Some(30), Some(3), None],
    [Some(40), Some(1), Some(3)],
    [Some(9), Some(2), Some(5)],
];
const SETS_WITH: &str = "GROUPING SETS, ROLLUP or CUBE with ";

#[derive(Clone, Debug, PartialEq, PartialOrd)]
pub(crate) enum Value {
    Null,
    Bool(bool),
    Int(i64),
    Text(String),
}

type Row = Vec<(ColumnId, Value)>;

pub(crate) struct Table {
    pub names: Vec<&'static str>,
    pub rows: Vec<Vec<Value>>,
    pub strict: bool,
}

fn standard() -> Table {
    Table {
        names: NAMES.to_vec(),
        rows: INPUT
            .iter()
            .map(|values| {
                values
                    .iter()
                    .map(|value| value.map_or(Value::Null, Value::Int))
                    .collect()
            })
            .collect(),
        strict: false,
    }
}

fn get(row: &Row, id: ColumnId) -> Value {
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
        other => panic!("no literal {other:?} in a row cell"),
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

fn call(name: &str, values: &[Value]) -> Value {
    match (name, values) {
        ("isnull", [value]) => Value::Bool(*value == Value::Null),
        ("isnotnull", [value]) => Value::Bool(*value != Value::Null),
        ("coalesce", _) => values
            .iter()
            .find(|value| **value != Value::Null)
            .cloned()
            .unwrap_or(Value::Null),
        ("and", _) => logic(values, false),
        ("or", _) => logic(values, true),
        (_, [Value::Null] | [Value::Null, _] | [_, Value::Null]) => Value::Null,
        ("+", [Value::Int(left), Value::Int(right)]) => Value::Int(left + right),
        ("-", [Value::Int(left), Value::Int(right)]) => Value::Int(left - right),
        ("*", [Value::Int(left), Value::Int(right)]) => Value::Int(left * right),
        ("abs", [Value::Int(number)]) => Value::Int(number.abs()),
        ("not" | "!", [Value::Bool(flag)]) => Value::Bool(!flag),
        ("=" | "==", [left, right]) => Value::Bool(left == right),
        (">", [left, right]) => Value::Bool(left > right),
        (">=", [left, right]) => Value::Bool(left >= right),
        ("<", [left, right]) => Value::Bool(left < right),
        ("<=", [left, right]) => Value::Bool(left <= right),
        ("upper", [Value::Text(text)]) => Value::Text(text.to_uppercase()),
        ("shiftright", [Value::Int(number), Value::Int(by)]) => Value::Int(number >> by),
        ("&", [Value::Int(left), Value::Int(right)]) => Value::Int(left & right),
        _ => panic!("no evaluation for {name} over {values:?}"),
    }
}

fn eval(expr: &Expr, row: &Row) -> Value {
    match expr {
        Expr::Column(found) => get(row, found.id),
        Expr::Literal(value) => scalar(value),
        Expr::Cast(cast) => eval(&cast.input, row),
        Expr::Call(found) => {
            let values: Vec<Value> = found
                .arguments
                .iter()
                .map(|argument| eval(argument, row))
                .collect();
            call(found.signature.id().name(), &values)
        }
        Expr::Case(case) => case
            .branches
            .iter()
            .find(|branch| eval(&branch.condition, row) == Value::Bool(true))
            .map_or_else(
                || {
                    case.otherwise
                        .as_ref()
                        .map_or(Value::Null, |other| eval(other, row))
                },
                |branch| eval(&branch.value, row),
            ),
        Expr::Outer(_)
        | Expr::Variable(_)
        | Expr::Field(_)
        | Expr::Element(_)
        | Expr::Lambda(_)
        | Expr::Subquery(_) => panic!("no evaluation for this expression kind"),
    }
}

fn aggregate(def: &AggregateDef, rows: &[&Row]) -> Value {
    let values: Vec<i64> = rows
        .iter()
        .map(|row| {
            def.call
                .arguments
                .first()
                .map_or(Value::Int(1), |argument| eval(argument, row))
        })
        .filter_map(|value| match value {
            Value::Int(number) => Some(number),
            Value::Bool(_) | Value::Text(_) => Some(0),
            Value::Null => None,
        })
        .collect();
    match def.call.signature.id().name() {
        "count" => Value::Int(i64::try_from(values.len()).unwrap_or(i64::MAX)),
        "sum" if values.is_empty() => Value::Null,
        "sum" => Value::Int(values.iter().sum()),
        "max" => values
            .iter()
            .max()
            .map_or(Value::Null, |most| Value::Int(*most)),
        other => panic!("no evaluation for the aggregate {other}"),
    }
}

fn key_id(key: &ProjectItem) -> ColumnId {
    match key {
        ProjectItem::Keep(kept) => kept.id,
        ProjectItem::Define(definition) => definition.column.id,
    }
}

fn group_values(node: &Aggregate, set: &[u32], row: &Row) -> Vec<Value> {
    node.keys
        .iter()
        .enumerate()
        .map(|(at, key)| {
            if !set
                .iter()
                .any(|kept| usize::try_from(*kept).ok() == Some(at))
            {
                return Value::Null;
            }
            match key {
                ProjectItem::Keep(kept) => get(row, kept.id),
                ProjectItem::Define(definition) => eval(&definition.value, row),
            }
        })
        .collect()
}

fn grouped(node: &Aggregate, table: &Table) -> Vec<Row> {
    let input = run(&node.input, table);
    let width = node.keys.len();
    let (sets, id) = match &node.grouping {
        Grouping::Sets { sets, id } => (sets.clone(), Some(id.id)),
        Grouping::Plain => (vec![(0..).take(width).collect()], None),
    };
    let mut out = Vec::new();
    for set in &sets {
        let mut groups: Vec<(Vec<Value>, Vec<&Row>)> = Vec::new();
        for row in &input {
            let values = group_values(node, set, row);
            match groups.iter_mut().find(|(seen, _)| *seen == values) {
                Some((_, rows)) => rows.push(row),
                None => groups.push((values, vec![row])),
            }
        }
        for (values, rows) in groups {
            let mut row: Row = node.keys.iter().map(key_id).zip(values).collect();
            if let Some(id) = id {
                let mask = i64::from_ne_bytes(left_out(set, width).to_ne_bytes());
                row.push((id, Value::Int(mask)));
            }
            row.extend(
                node.aggregates
                    .iter()
                    .map(|def| (def.column.id, aggregate(def, &rows))),
            );
            out.push(row);
        }
    }
    out
}

fn ordered(keys: &[SortKey], left: &Row, right: &Row) -> Ordering {
    for key in keys {
        let found = match (eval(&key.value, left), eval(&key.value, right)) {
            (Value::Null, Value::Null) => Ordering::Equal,
            (Value::Null, _) if key.nulls_first => Ordering::Less,
            (Value::Null, _) => Ordering::Greater,
            (_, Value::Null) if key.nulls_first => Ordering::Greater,
            (_, Value::Null) => Ordering::Less,
            (one, other) if key.ascending => one.partial_cmp(&other).unwrap_or(Ordering::Equal),
            (one, other) => other.partial_cmp(&one).unwrap_or(Ordering::Equal),
        };
        if found != Ordering::Equal {
            return found;
        }
    }
    Ordering::Equal
}

fn scanned(columns: &[repark_plan_logical::ScanColumn], table: &Table) -> Vec<Row> {
    table
        .rows
        .iter()
        .map(|values| {
            columns
                .iter()
                .filter_map(|scan| {
                    let at = table
                        .names
                        .iter()
                        .position(|name| *name == scan.column.label);
                    let value = match at {
                        Some(at) => values[at].clone(),
                        None if table.strict => return None,
                        None => Value::Null,
                    };
                    Some((scan.column.id, value))
                })
                .collect()
        })
        .collect()
}

fn run(plan: &Plan, table: &Table) -> Vec<Row> {
    match plan {
        Plan::Scan(scan) => scanned(&scan.columns, table),
        Plan::Project(node) => run(&node.input, table)
            .iter()
            .map(|row| {
                node.items
                    .iter()
                    .map(|item| match item {
                        ProjectItem::Keep(kept) => (kept.id, get(row, kept.id)),
                        ProjectItem::Define(definition) => {
                            (definition.column.id, eval(&definition.value, row))
                        }
                    })
                    .collect()
            })
            .collect(),
        Plan::Filter(node) => run(&node.input, table)
            .into_iter()
            .filter(|row| eval(&node.condition, row) == Value::Bool(true))
            .collect(),
        Plan::Sort(node) => {
            let mut rows = run(&node.input, table);
            rows.sort_by(|left, right| ordered(&node.keys, left, right));
            rows
        }
        Plan::Aggregate(node) => grouped(node, table),
        Plan::Limit(node) => run(&node.input, table)
            .into_iter()
            .skip(usize::try_from(node.offset).unwrap_or(usize::MAX))
            .take(node.fetch.map_or(usize::MAX, |fetch| {
                usize::try_from(fetch).unwrap_or(usize::MAX)
            }))
            .collect(),
        Plan::Values(_)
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
    }
}

pub(crate) fn rows_of(statement: &Statement, sorted: bool) -> String {
    rows_in(statement, sorted, &standard())
}

pub(crate) fn rows_in(statement: &Statement, sorted: bool, table: &Table) -> String {
    let Statement::Query(query) = statement else {
        panic!("not a query");
    };
    let ids: Vec<ColumnId> = statement
        .output()
        .iter()
        .map(|column| column.column.id)
        .collect();
    let width = query.input.shows().len();
    if width != ids.len() {
        return format!("{width} columns shown where the output holds {}", ids.len());
    }
    let mut rows: Vec<String> = run(&query.input, table)
        .iter()
        .map(|row| {
            let values: Vec<String> = ids.iter().map(|id| shown(&get(row, *id))).collect();
            format!("({})", values.join(", "))
        })
        .collect();
    if !sorted {
        rows.sort();
    }
    format!("[{}]", rows.join(", "))
}

#[test]
fn a_grouping_set_query_that_binds_returns_sparks_rows_and_else_falls_back_by_name() {
    let lookup = every_function();
    let world = world(&["CREATE TABLE ice.ns.d (k INT, v INT)".to_string()]);
    let cells = std::fs::read_to_string(fixture("sets.rows.tsv")).unwrap();
    let mut wrong = Vec::new();
    for line in cells.lines() {
        let [cell, text, spark, wanted] = line.split('\t').collect::<Vec<_>>()[..] else {
            panic!("{line}");
        };
        let bound = bind(&world, text, false, &lookup);
        if let (Some(condition), Err(error)) = (spark.strip_prefix("ERROR "), &bound)
            && !is_not_yet(error)
            && error.condition().name() != condition
        {
            wrong.push(format!(
                "{cell} {text}: {} where {condition}",
                error.condition().name()
            ));
        }
        let mine = match bound {
            Ok(statement) => catch_unwind(AssertUnwindSafe(|| {
                rows_of(&statement, text.contains("ORDER BY"))
            }))
            .unwrap_or_else(|_| "a plan the test cannot evaluate".to_string()),
            Err(error) if is_not_yet(&error) => error
                .parameter("construct")
                .map(|what| what.strip_prefix(SETS_WITH).unwrap_or(what).to_string())
                .unwrap_or_default(),
            Err(error) => format!("{:?}", error.condition()),
        };
        let expected = if wanted == "rows" { spark } else { wanted };
        if mine != expected {
            wrong.push(format!("{cell} {text}: {mine} where {expected}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}
