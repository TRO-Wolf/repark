use repark_plan_logical::{ColumnId, Expr, Generate, Join, JoinKind, Plan, Statement};
use repark_types::DataType;

use super::{Row, Value, eval, table};
use crate::support::{bind, every_function, is_not_yet};

const FIXTURE: &str = "lateral.rows.tsv";

pub(super) fn structs(items: &[Option<(i64, Option<&str>)>]) -> Value {
    Value::List(
        items
            .iter()
            .map(|item| {
                item.map_or(Value::Null, |(x, y)| {
                    Value::Struct(vec![
                        ("x".to_string(), Value::Int(x)),
                        (
                            "y".to_string(),
                            y.map_or(Value::Null, |y| Value::Text(y.to_string())),
                        ),
                    ])
                })
            })
            .collect(),
    )
}

pub(super) fn built(expr: &Expr, values: Vec<Value>) -> Value {
    let made = expr.data_type();
    let DataType::Struct(fields) = &made else {
        panic!("a struct call that makes no struct");
    };
    let values: Vec<Value> = if let Expr::Call(found) = expr
        && found.signature.id().name() == "named_struct"
    {
        values.into_iter().skip(1).step_by(2).collect()
    } else {
        values
    };
    Value::Struct(
        fields
            .iter()
            .map(|field| field.name().to_string())
            .zip(values)
            .collect(),
    )
}

fn field_of(text: &Value, name: &Value) -> Value {
    let (Value::Text(text), Value::Text(name)) = (text, name) else {
        return Value::Null;
    };
    let Some(inner) = text
        .strip_prefix('{')
        .and_then(|rest| rest.strip_suffix('}'))
    else {
        return Value::Null;
    };
    inner
        .split(',')
        .filter_map(|pair| pair.split_once(':'))
        .find(|(key, _)| key.trim_matches('"') == name)
        .map_or(Value::Null, |(_, found)| {
            Value::Text(found.trim_matches('"').to_string())
        })
}

fn counted(at: usize) -> Value {
    Value::Int(i64::try_from(at).unwrap())
}

fn stepped(start: i64, end: i64, step: i64) -> Vec<Vec<Value>> {
    let mut out = Vec::new();
    let mut at = start;
    while (step > 0 && at < end) || (step < 0 && at > end) {
        out.push(vec![Value::Int(at)]);
        at += step;
    }
    out
}

fn produced(name: &str, values: &[Value], width: usize) -> Vec<Vec<Value>> {
    match (name, values) {
        ("explode" | "posexplode" | "inline", [Value::Null]) => Vec::new(),
        ("explode", [Value::List(items)]) => items.iter().map(|item| vec![item.clone()]).collect(),
        ("explode", [Value::Map(entries)]) => entries
            .iter()
            .map(|(key, found)| vec![key.clone(), found.clone()])
            .collect(),
        ("posexplode", [Value::List(items)]) => items
            .iter()
            .enumerate()
            .map(|(at, item)| vec![counted(at), item.clone()])
            .collect(),
        ("posexplode", [Value::Map(entries)]) => entries
            .iter()
            .enumerate()
            .map(|(at, (key, found))| vec![counted(at), key.clone(), found.clone()])
            .collect(),
        ("inline", [Value::List(items)]) => items
            .iter()
            .map(|item| match item {
                Value::Struct(fields) => fields.iter().map(|(_, found)| found.clone()).collect(),
                _ => vec![Value::Null; width],
            })
            .collect(),
        ("stack", [Value::Int(count), rest @ ..]) => (0..usize::try_from(*count).unwrap())
            .map(|at| {
                (0..width)
                    .map(|place| rest.get(at * width + place).cloned().unwrap_or(Value::Null))
                    .collect()
            })
            .collect(),
        ("json_tuple", [text, names @ ..]) => {
            vec![names.iter().map(|name| field_of(text, name)).collect()]
        }
        ("range", [Value::Int(start), Value::Int(end), Value::Int(step), ..]) => {
            stepped(*start, *end, *step)
        }
        _ => panic!("no generator {name} over {values:?}"),
    }
}

pub(super) fn generated(node: &Generate, input: Vec<Row>) -> Vec<Row> {
    let name = node.call.signature.id().name().trim_end_matches("_outer");
    let ids: Vec<ColumnId> = node.columns.iter().map(|column| column.id).collect();
    let mut out = Vec::new();
    for row in input {
        let values: Vec<Value> = node
            .call
            .arguments
            .iter()
            .map(|argument| eval(argument, &row, &[]))
            .collect();
        let mut made = produced(name, &values, ids.len());
        if made.is_empty() && node.outer {
            made.push(vec![Value::Null; ids.len()]);
        }
        for values in made {
            let mut next = row.clone();
            next.extend(ids.iter().copied().zip(values));
            out.push(next);
        }
    }
    out
}

pub(super) fn joined(node: &Join, left: Vec<Row>, right: &[Row]) -> Vec<Row> {
    let blank: Row = node
        .right
        .shows()
        .iter()
        .map(|shown| (shown.id, Value::Null))
        .collect();
    let mut out = Vec::new();
    for one in left {
        let mut matched = false;
        for other in right {
            let mut row = one.clone();
            row.extend(other.iter().cloned());
            let kept = node
                .condition
                .as_ref()
                .is_none_or(|condition| eval(condition, &row, &[]) == Value::Bool(true));
            if kept {
                matched = true;
                out.push(row);
            }
        }
        if !matched && node.kind == JoinKind::Left {
            let mut row = one;
            row.extend(blank.iter().cloned());
            out.push(row);
        }
    }
    out
}

fn top(statement: &Statement) -> &Plan {
    let Statement::Query(query) = statement else {
        panic!("not a query");
    };
    let mut plan = &query.input;
    while let Plan::Project(node) = plan {
        plan = &node.input;
    }
    plan
}

fn shape(text: &str) -> String {
    let bound = bind(&table(), text, false, &every_function()).unwrap();
    match top(&bound) {
        Plan::Generate(node) => format!(
            "generate {} outer {} over {} with {:?}",
            node.call.signature.id().name(),
            node.outer,
            node.input.shows().len(),
            node.columns
                .iter()
                .map(|column| (column.data_type.simple_string(), column.nullable))
                .collect::<Vec<_>>()
        ),
        Plan::Filter(node) => format!(
            "filter over {}",
            matches!(node.input.as_ref(), Plan::Generate(found) if !found.outer)
        ),
        Plan::Join(node) => format!("join {:?} {}", node.kind, node.condition.is_some()),
        _ => "another plan".to_string(),
    }
}

#[test]
fn a_lateral_table_function_binds_to_sparks_names_types_and_rows() {
    let wrong = super::checked_in(FIXTURE, &['l'], true);
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn a_lateral_form_spark_refuses_or_the_engine_cannot_bind_gives_sparks_condition_or_its_own_name() {
    let wrong = super::checked_in(FIXTURE, &['l'], false);
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn a_lateral_generator_without_a_condition_is_the_generate_a_lateral_view_binds() {
    let view = shape("SELECT id, v FROM ice.ns.h LATERAL VIEW explode(a) t AS v");
    let joined = shape("SELECT id, v FROM ice.ns.h, LATERAL explode(a) t(v)");
    let crossed = shape("SELECT id, v FROM ice.ns.h CROSS JOIN LATERAL explode(a) t(v)");
    assert_eq!(
        view,
        "generate explode outer false over 9 with [(\"int\", true)]"
    );
    assert_eq!(joined, view);
    assert_eq!(crossed, view);
    let outer = shape("SELECT id, q FROM ice.ns.h LEFT JOIN LATERAL posexplode(a) t(q, v) ON true");
    assert_eq!(
        outer,
        "generate posexplode outer true over 9 with [(\"int\", true), (\"int\", true)]"
    );
    let inner = shape("SELECT id, q FROM ice.ns.h, LATERAL posexplode(a) t(q, v)");
    assert_eq!(
        inner,
        "generate posexplode outer false over 9 with [(\"int\", false), (\"int\", true)]"
    );
}

#[test]
fn a_lateral_condition_filters_an_inner_generate_and_an_uncorrelated_call_joins() {
    let filtered = shape("SELECT id, v FROM ice.ns.h JOIN LATERAL explode(a) t(v) ON v > id");
    assert_eq!(filtered, "filter over true");
    let ranged = shape("SELECT id, r FROM ice.ns.h LEFT JOIN LATERAL range(3) t(r) ON r > id");
    assert_eq!(ranged, "join Left true");
    let constant =
        shape("SELECT id, r FROM ice.ns.h LEFT JOIN LATERAL explode(array(1)) t(r) ON r > id");
    assert_eq!(constant, "join Left true");
    let plain = shape("SELECT id, r FROM ice.ns.h, LATERAL range(2) t(r)");
    assert_eq!(plain, "join Inner false");
}

#[test]
fn a_lateral_subquery_and_a_join_without_lateral_keep_their_answers() {
    let world = table();
    let lookup = every_function();
    let subquery = bind(
        &world,
        "SELECT * FROM ice.ns.h x, LATERAL (SELECT x.id)",
        false,
        &lookup,
    )
    .unwrap_err();
    assert!(is_not_yet(&subquery));
    assert_eq!(subquery.parameter("construct"), Some("a LATERAL subquery"));
    assert_eq!(subquery.parameter("unit"), Some("A4"));
    let plain = bind(
        &world,
        "SELECT id, col FROM ice.ns.h, explode(a)",
        false,
        &lookup,
    )
    .unwrap_err();
    assert!(is_not_yet(&plain));
    assert_eq!(
        plain.parameter("construct"),
        Some("a column of an earlier relation in a table function's argument")
    );
}
