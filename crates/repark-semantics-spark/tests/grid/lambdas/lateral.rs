use repark_plan_logical::{
    Aggregate, AggregateCall, ColumnId, DependentJoin, DependentKind, Expr, Generate, Join,
    JoinKind, Plan, ProjectItem, SetKind, SetOperation, Statement,
};
use repark_types::DataType;

use super::{Row, Value, eval, get, table, within};
use crate::support::{bind, every_function, is_not_yet};

mod from;
mod sets;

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

pub(super) fn generated(node: &Generate, input: Vec<Row>, outer: &Row) -> Vec<Row> {
    let name = node.call.signature.id().name().trim_end_matches("_outer");
    let ids: Vec<ColumnId> = node.columns.iter().map(|column| column.id).collect();
    let mut out = Vec::new();
    for row in input {
        let values: Vec<Value> = node
            .call
            .arguments
            .iter()
            .map(|argument| eval(argument, &row, outer))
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

pub(super) fn joined(node: &Join, left: Vec<Row>, right: &[Row], outer: &Row) -> Vec<Row> {
    let blank: Row = node
        .right
        .shows()
        .iter()
        .map(|shown| (shown.id, Value::Null))
        .collect();
    let existence = matches!(node.kind, JoinKind::Semi | JoinKind::Anti);
    let mut out = Vec::new();
    for one in left {
        let mut matched = false;
        for other in right {
            let mut row = one.clone();
            row.extend(other.iter().cloned());
            let kept = node
                .condition
                .as_ref()
                .is_none_or(|condition| eval(condition, &row, outer) == Value::Bool(true));
            if kept {
                matched = true;
                if !existence {
                    out.push(row);
                }
            }
        }
        if matched == (node.kind == JoinKind::Semi) && existence {
            out.push(one);
        } else if !matched && node.kind == JoinKind::Left {
            let mut row = one;
            row.extend(blank.iter().cloned());
            out.push(row);
        }
    }
    out
}

pub(super) fn dependent(node: &DependentJoin, left: Vec<Row>, outer: &Row) -> Vec<Row> {
    let blank: Row = node
        .inner
        .shows()
        .iter()
        .map(|shown| (shown.id, Value::Null))
        .collect();
    let mut out = Vec::new();
    for one in left {
        let mut scope = outer.clone();
        scope.extend(one.iter().cloned());
        let mut matched = false;
        for other in within(&node.inner, &scope) {
            let mut row = one.clone();
            row.extend(other);
            let kept = node
                .condition
                .as_ref()
                .is_none_or(|condition| eval(condition, &row, outer) == Value::Bool(true));
            if kept {
                matched = true;
                out.push(row);
            }
        }
        if !matched && matches!(node.kind, DependentKind::Left) {
            let mut row = one;
            row.extend(blank.iter().cloned());
            out.push(row);
        }
    }
    out
}

fn keyed(item: &ProjectItem, row: &Row, outer: &Row) -> (ColumnId, Value) {
    match item {
        ProjectItem::Keep(kept) => (kept.id, get(row, kept.id)),
        ProjectItem::Define(definition) => {
            (definition.column.id, eval(&definition.value, row, outer))
        }
    }
}

fn folded(call: &AggregateCall, rows: &[Row], outer: &Row) -> Value {
    let present: Vec<Value> = rows
        .iter()
        .map(|row| super::eval_all(&call.arguments, row, outer))
        .filter(|values| !values.contains(&Value::Null))
        .map(|values| values.first().cloned().unwrap_or(Value::Int(1)))
        .collect();
    let best = |wins: fn(&Value, &Value) -> bool| {
        present.iter().fold(Value::Null, |kept, next| {
            if kept == Value::Null || wins(next, &kept) {
                next.clone()
            } else {
                kept
            }
        })
    };
    match call.signature.id().name() {
        "count" => counted(present.len()),
        "sum" if present.is_empty() => Value::Null,
        "sum" => Value::Int(
            present
                .iter()
                .map(|value| match value {
                    Value::Int(number) => *number,
                    other => panic!("no sum over {other:?}"),
                })
                .sum(),
        ),
        "max" => best(|next, kept| next > kept),
        "min" => best(|next, kept| next < kept),
        other => panic!("no evaluation for the aggregate {other}"),
    }
}

pub(super) fn aggregated(node: &Aggregate, input: Vec<Row>, outer: &Row) -> Vec<Row> {
    let mut groups: Vec<(Row, Vec<Row>)> = Vec::new();
    for row in input {
        let key: Row = node
            .keys
            .iter()
            .map(|item| keyed(item, &row, outer))
            .collect();
        match groups.iter_mut().find(|(seen, _)| *seen == key) {
            Some((_, rows)) => rows.push(row),
            None => groups.push((key, vec![row])),
        }
    }
    if groups.is_empty() && node.keys.is_empty() {
        groups.push((Vec::new(), Vec::new()));
    }
    groups
        .into_iter()
        .map(|(mut key, rows)| {
            for definition in &node.aggregates {
                key.push((definition.column.id, folded(&definition.call, &rows, outer)));
            }
            key
        })
        .collect()
}

pub(super) fn combined(node: &SetOperation, inputs: Vec<(Vec<ColumnId>, Vec<Row>)>) -> Vec<Row> {
    let mut sides = inputs.into_iter().map(|(ids, rows)| {
        rows.iter()
            .map(|row| ids.iter().map(|id| get(row, *id)).collect::<Vec<Value>>())
            .collect::<Vec<_>>()
    });
    let mut kept = sides.next().unwrap_or_default();
    for other in sides {
        let mut pool = other.clone();
        let mut taken = |row: &Vec<Value>| {
            if node.distinct {
                return other.contains(row);
            }
            pool.iter()
                .position(|seen| seen == row)
                .map(|at| pool.remove(at))
                .is_some()
        };
        kept = match node.kind {
            SetKind::Union => kept.into_iter().chain(other.clone()).collect(),
            SetKind::Intersect => kept.into_iter().filter(|row| taken(row)).collect(),
            SetKind::Except => kept.into_iter().filter(|row| !taken(row)).collect(),
        };
        if node.distinct {
            let mut seen: Vec<Vec<Value>> = Vec::new();
            kept.retain(|row| {
                let fresh = !seen.contains(row);
                if fresh {
                    seen.push(row.clone());
                }
                fresh
            });
        }
    }
    kept.into_iter()
        .map(|values| {
            node.columns
                .iter()
                .map(|column| column.id)
                .zip(values)
                .collect()
        })
        .collect()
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
fn a_generator_over_a_subquery_binds_where_spark_answers_and_falls_back_by_name_where_it_refuses() {
    let wrong = super::checked_in(FIXTURE, &['v'], false);
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn a_window_named_by_a_group_by_key_falls_back_and_its_neighbours_bind_to_sparks_names_and_types() {
    let wrong = super::checked_in(FIXTURE, &['w'], false);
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
        "SELECT * FROM ice.ns.h x, LATERAL (SELECT coalesce(x.*))",
        false,
        &lookup,
    )
    .unwrap_err();
    assert!(is_not_yet(&subquery));
    assert_eq!(
        subquery.parameter("construct"),
        Some("a LATERAL subquery with an outer star in its select list")
    );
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

#[test]
fn a_lateral_subquery_binds_to_sparks_names_types_and_rows() {
    let wrong = super::checked_in(FIXTURE, &['s'], true);
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn a_lateral_subquery_spark_refuses_or_the_engine_cannot_bind_gives_sparks_condition_or_its_own_name()
 {
    let wrong = super::checked_in(FIXTURE, &['s'], false);
    assert!(wrong.is_empty(), "{wrong:#?}");
}

fn labels(plan: &Plan, out: &mut Vec<(ColumnId, String)>) {
    if let Plan::Scan(scan) = plan {
        out.extend(
            scan.columns
                .iter()
                .map(|column| (column.column.id, column.column.label.clone())),
        );
    }
    for input in plan.inputs() {
        labels(input, out);
    }
}

fn read(expr: &Expr, out: &mut Vec<ColumnId>) {
    if let Expr::Column(found) = expr {
        out.push(found.id);
    }
    if let Expr::Outer(_) = expr {
        out.push(ColumnId::new(0));
    }
    for child in expr.children() {
        read(child, out);
    }
}

fn dependent_shape(text: &str) -> String {
    let bound = bind(&table(), text, false, &every_function()).unwrap();
    let Plan::DependentJoin(node) = top(&bound) else {
        return "another plan".to_string();
    };
    let mut named = Vec::new();
    labels(&node.outer, &mut named);
    let correlation: Vec<String> = node
        .correlation
        .iter()
        .map(|id| {
            named
                .iter()
                .find(|(at, _)| at == id)
                .map_or_else(|| "?".to_string(), |(_, label)| label.clone())
        })
        .collect();
    let sides = node
        .condition
        .as_ref()
        .map_or("none".to_string(), |condition| {
            let mut ids = Vec::new();
            read(condition, &mut ids);
            let left = node.outer.shows();
            let right = node.inner.shows();
            format!(
                "left {} right {} outer {}",
                ids.iter()
                    .any(|id| left.iter().any(|shown| shown.id == *id)),
                ids.iter()
                    .any(|id| right.iter().any(|shown| shown.id == *id)),
                ids.contains(&ColumnId::new(0))
            )
        });
    let set = sets::set_shape(&node.inner, &named);
    format!(
        "{:?} [{}] {sides}{set}",
        node.kind,
        correlation.join(" && ")
    )
}

#[test]
fn a_lateral_subquery_is_a_dependent_join_with_sparks_kind_condition_and_correlation() {
    let h = "ice.ns.h";
    let cases = [
        (
            format!(
                "SELECT x.id, s.v FROM {h} x, LATERAL (SELECT y.id AS v FROM {h} y WHERE y.id = x.k) s"
            ),
            "Inner [k] none",
        ),
        (
            format!(
                "SELECT x.id, s.v FROM {h} x, LATERAL (SELECT y.id AS v FROM {h} y WHERE y.k = x.k AND y.id < x.id) s"
            ),
            "Inner [id && k] none",
        ),
        (
            format!(
                "SELECT x.id, s.v FROM {h} x LEFT JOIN LATERAL (SELECT y.id AS v FROM {h} y WHERE y.id <= x.k) s ON s.v >= x.id"
            ),
            "Left [k] left true right true outer false",
        ),
        (
            format!(
                "SELECT x.id, s.v FROM {h} x LEFT JOIN LATERAL (SELECT y.id AS v FROM {h} y WHERE y.id = x.k) s"
            ),
            "Left [k] none",
        ),
        (
            format!(
                "SELECT x.id, s.v FROM {h} x JOIN LATERAL (SELECT y.id AS v FROM {h} y) s ON s.v = x.k"
            ),
            "Inner [] left true right true outer false",
        ),
        (
            format!(
                "SELECT x.id, s.c FROM {h} x CROSS JOIN LATERAL (SELECT count(*) AS c FROM {h} y WHERE y.id = x.k) s"
            ),
            "Inner [k] none",
        ),
        (
            format!(
                "SELECT x.id, s.v FROM {h} x, LATERAL (SELECT h.id AS v FROM {h} WHERE h.id = x.k) s"
            ),
            "Inner [k] none",
        ),
        (
            format!(
                "SELECT l.id, s.* FROM {h} l, LATERAL (SELECT t.w2 FROM {h} r, LATERAL (SELECT r2.id AS w2 FROM {h} r2 WHERE r2.k = r.k) t WHERE r.id = l.k) s"
            ),
            "Inner [k] none",
        ),
        (
            format!(
                "SELECT l.id, s.* FROM {h} l LEFT JOIN LATERAL (SELECT r.id AS v, t.c FROM {h} r, LATERAL (SELECT count(*) AS c FROM {h} r2 WHERE r2.id <= r.id) t WHERE r.k = l.id) s"
            ),
            "Left [id] none",
        ),
        (
            format!("SELECT x.id, s.c FROM {h} x, LATERAL (SELECT x.k + 1 AS c) s"),
            "Inner [k] none",
        ),
        (
            format!("SELECT x.id, s.c FROM {h} x, LATERAL (SELECT k + 1 AS c) s"),
            "Inner [k] none",
        ),
        (
            format!(
                "SELECT x.id, s.* FROM {h} x LEFT JOIN LATERAL (SELECT x.k AS c, y.s AS d FROM {h} y WHERE y.id = x.id) s ON s.c > 1"
            ),
            "Left [id && k] left false right true outer false",
        ),
        (
            format!(
                "SELECT x.id, s.c FROM {h} x JOIN LATERAL (SELECT x.s AS c WHERE x.k > 1) s ON x.id > 1"
            ),
            "Inner [s && k] left true right false outer false",
        ),
        (
            format!("SELECT x.id, s.c FROM {h} x, LATERAL (SELECT k AS c FROM {h} y) s"),
            "Inner [] none",
        ),
        (
            format!(
                "SELECT x.id, s2.c FROM {h} x, LATERAL (SELECT s1.c + x.id AS c FROM {h} y, LATERAL (SELECT y.id + 1 AS c) s1 WHERE y.id = x.k) s2"
            ),
            "Inner [id && k] none",
        ),
    ];
    let mut wrong = Vec::new();
    for (text, wanted) in cases.into_iter().chain(sets::set_cases(h)) {
        let found = dependent_shape(&text);
        if found != wanted {
            wrong.push(format!("{text}: {found} where {wanted}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn a_lateral_subquery_the_engine_cannot_bind_falls_back_by_the_name_of_its_position() {
    let h = "ice.ns.h";
    let first =
        format!("SELECT * FROM {h} z JOIN {h} w ON z.nosuch = 1 CROSS JOIN (SELECT * FROM {h} x,");
    let mut cases = position_cases_first_half(h, &first);
    cases.extend(position_cases_second_half(h, &first));
    let world = table();
    let lookup = every_function();
    let mut wrong = Vec::new();
    for (text, wanted) in cases {
        match bind(&world, &text, false, &lookup) {
            Err(error) if is_not_yet(&error) => {
                let construct = error.parameter("construct").unwrap_or_default();
                if construct != wanted {
                    wrong.push(format!("{text}: {construct} where {wanted}"));
                }
            }
            Err(error) if error.condition().name() == wanted => {}
            Err(error) => wrong.push(format!(
                "{text}: {} where {wanted}",
                error.condition().name()
            )),
            Ok(_) => wrong.push(format!("{text}: binds where {wanted}")),
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

fn position_cases_first_half(h: &str, first: &str) -> Vec<(String, &'static str)> {
    vec![
        (
            format!("{first} LATERAL (SELECT sum(k) OVER () AS c)) q"),
            "a LATERAL subquery with an outer reference in a window function",
        ),
        (
            format!(
                "{first} LATERAL (SELECT y.k, x.id + count(*) AS c FROM {h} y GROUP BY y.k) s) q"
            ),
            "a LATERAL subquery with an outer reference in an aggregate query",
        ),
        (
            format!("{first} LATERAL (SELECT x.k + 1 AS c) s) q"),
            "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        ),
        (
            format!("{first} LATERAL (SELECT sum(x.k) AS c) s) q"),
            "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        ),
        (
            format!("SELECT * FROM {h} x, LATERAL (SELECT sum(x.k) AS c) s"),
            "a LATERAL subquery with an outer reference in an aggregate query",
        ),
        (
            format!("SELECT * FROM {h} x, LATERAL (SELECT x.k AS c, count(*) AS n FROM {h} y) s"),
            "a LATERAL subquery with an outer reference in an aggregate query",
        ),
        (
            format!(
                "SELECT * FROM (SELECT id AS lid, k AS lk FROM {h}) x, LATERAL (SELECT lk, count(*) AS n FROM {h} y) s"
            ),
            "a LATERAL subquery with an outer reference in an aggregate query",
        ),
        (
            format!(
                "SELECT * FROM (SELECT id AS lid, k AS lk FROM {h}) x, LATERAL (SELECT sum(lk) OVER () AS c FROM {h} y) s"
            ),
            "a LATERAL subquery with an outer reference in a window function",
        ),
        (
            format!("SELECT * FROM {h} x, {h} z, LATERAL (SELECT k AS c) s"),
            "a LATERAL subquery with an ambiguous outer reference",
        ),
        (
            format!(
                "SELECT * FROM (SELECT id AS v FROM {h}) x, (SELECT k AS v FROM {h}) z, LATERAL (SELECT y.id FROM {h} y WHERE y.k = v) s"
            ),
            "a LATERAL subquery with an ambiguous outer reference",
        ),
        (
            format!("SELECT * FROM {h} x, LATERAL (SELECT x.k + 10 AS k, k AS c) s"),
            "a lateral column alias",
        ),
        (
            format!("SELECT x.id, (SELECT x.k + 1) AS c FROM {h} x"),
            "an outer reference",
        ),
        (
            format!("SELECT x.id FROM {h} x WHERE EXISTS (SELECT x.k)"),
            "an outer reference",
        ),
        (
            format!("SELECT x.id FROM {h} x WHERE x.id IN (SELECT x.k FROM {h} y)"),
            "an outer reference",
        ),
    ]
}

fn position_cases_second_half(h: &str, first: &str) -> Vec<(String, &'static str)> {
    let mut cases = position_cases_clauses(h, first);
    cases.extend(position_cases_set_operations(h, first));
    cases.extend(position_cases_stars_and_others(h, first));
    cases
}

fn position_cases_clauses(h: &str, first: &str) -> Vec<(String, &'static str)> {
    vec![
        (
            format!("SELECT * FROM {h} x, LATERAL (SELECT (SELECT x.k) AS c) s"),
            "an outer reference",
        ),
        (
            format!(
                "SELECT * FROM {h} x WHERE EXISTS (SELECT 1 FROM {h} y, LATERAL (SELECT s1.c FROM {h} z, LATERAL (SELECT z.id + x.k AS c) s1) s2)"
            ),
            "a LATERAL subquery with an outer reference in a nested LATERAL join",
        ),
        (
            format!("{first} LATERAL (SELECT count(*) AS c FROM {h} y GROUP BY y.k + x.k) s) q"),
            "a LATERAL subquery with an outer reference in its GROUP BY",
        ),
        (
            format!(
                "{first} LATERAL (SELECT y.k FROM {h} y GROUP BY y.k HAVING max(x.id) > 0) s) q"
            ),
            "a LATERAL subquery with an outer reference in its HAVING or ORDER BY",
        ),
        (
            format!("{first} LATERAL (SELECT y.id FROM {h} y ORDER BY x.id) s) q"),
            "a LATERAL subquery with an outer reference in its HAVING or ORDER BY",
        ),
        (
            format!("{first} LATERAL (SELECT y.id FROM {h} y JOIN {h} v ON v.id = x.k) s) q"),
            "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        ),
    ]
}

fn position_cases_set_operations(h: &str, first: &str) -> Vec<(String, &'static str)> {
    vec![
        (
            format!(
                "{first} LATERAL (SELECT y.id FROM {h} y WHERE y.id = x.k UNION ALL SELECT 9) s) q"
            ),
            "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        ),
        (
            format!(
                "{first} LATERAL (SELECT y.k FROM {h} y GROUP BY y.k, x.k UNION ALL SELECT 9) s) q"
            ),
            "a LATERAL subquery with an outer reference in its GROUP BY",
        ),
        (
            format!(
                "{first} LATERAL (SELECT y.id FROM {h} y UNION ALL SELECT y.k FROM {h} y GROUP BY y.k, x.k) s) q"
            ),
            "a LATERAL subquery with an outer reference in its GROUP BY",
        ),
        (
            format!(
                "{first} LATERAL (SELECT 9 AS v UNION ALL SELECT y.k FROM {h} y GROUP BY y.k HAVING max(y.id) > x.k) s) q"
            ),
            "a LATERAL subquery with an outer reference in its HAVING or ORDER BY",
        ),
        (
            format!(
                "{first} LATERAL (SELECT y.id AS v FROM {h} y UNION ALL SELECT 9 ORDER BY v + x.k) s) q"
            ),
            "a LATERAL subquery with an outer reference in its HAVING or ORDER BY",
        ),
        (
            format!(
                "{first} LATERAL (SELECT 9 AS v UNION ALL SELECT y.id FROM {h} y JOIN {h} v ON v.id = x.k) s) q"
            ),
            "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        ),
        (
            format!(
                "{first} LATERAL (SELECT 9 AS v UNION (SELECT 8 INTERSECT SELECT count(*) + x.k FROM {h} y)) s) q"
            ),
            "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        ),
        (
            format!(
                "SELECT * FROM {h} x, LATERAL (SELECT 9 AS v UNION (SELECT 8 INTERSECT SELECT count(*) + x.k FROM {h} y)) s"
            ),
            "a LATERAL subquery with an outer reference in an aggregate query",
        ),
        (
            format!(
                "{first} LATERAL (SELECT 9 AS v UNION ALL SELECT sum(y.id) OVER (ORDER BY x.k) FROM {h} y) s) q"
            ),
            "a LATERAL subquery with an outer reference in a window function",
        ),
        (
            format!(
                "{first} LATERAL (SELECT 9 AS v EXCEPT SELECT y.id FROM {h} y, LATERAL (SELECT x.k AS u) t) s) q"
            ),
            "a LATERAL subquery with an outer reference in a nested LATERAL join",
        ),
        (
            format!("SELECT * FROM {h} x, LATERAL (SELECT 9 AS v UNION ALL SELECT size(x.m)) s"),
            "a LATERAL subquery with an outer reference of a map type",
        ),
        (
            format!(
                "SELECT * FROM {h} x, LATERAL (SELECT y.id AS v FROM {h} y WHERE size(x.m) > 1 INTERSECT SELECT 9) s"
            ),
            "a LATERAL subquery with an outer reference of a map type",
        ),
        (
            format!("SELECT * FROM {h} x, LATERAL (SELECT 9 AS v UNION SELECT x.k + rand()) s"),
            "a LATERAL subquery that is not deterministic",
        ),
        (
            format!(
                "SELECT * FROM {h} x WHERE EXISTS (SELECT 1 FROM {h} y WHERE y.id = 1 UNION ALL SELECT x.k)"
            ),
            "an outer reference",
        ),
        (
            format!(
                "SELECT x.id, (SELECT max(v) FROM (SELECT y.id AS v FROM {h} y WHERE y.k = x.k UNION ALL SELECT 9) d) AS m FROM {h} x"
            ),
            "an outer reference",
        ),
        (
            format!(
                "SELECT * FROM {h} x WHERE x.k IN (SELECT y.id FROM {h} y WHERE y.k = x.k UNION ALL SELECT 9)"
            ),
            "an outer reference",
        ),
    ]
}

fn position_cases_stars_and_others(h: &str, first: &str) -> Vec<(String, &'static str)> {
    vec![
        (
            format!(
                "{first} LATERAL (WITH c AS (SELECT id FROM {h}) SELECT c.id FROM c WHERE c.id = x.k) s) q"
            ),
            "a LATERAL subquery that starts with WITH",
        ),
        (
            format!("{first} LATERAL (SELECT x.*) s) q"),
            "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        ),
        (
            format!("{first} LATERAL (SELECT coalesce(x.*))) q"),
            "a LATERAL subquery with an outer star in its select list",
        ),
        (
            format!("{first} LATERAL (SELECT x.* EXCEPT (k) FROM {h} y WHERE y.id = x.k)) q"),
            "a LATERAL subquery with an outer star in its select list",
        ),
        (
            format!("{first} LATERAL (SELECT 9 AS v UNION ALL SELECT abs(x.*))) q"),
            "a LATERAL subquery with an outer star in its select list",
        ),
        (
            format!(
                "SELECT * FROM (SELECT named_struct('f', id) AS st FROM {h}) x, LATERAL (SELECT x.st.*) s"
            ),
            "a LATERAL subquery with an outer star in its select list",
        ),
        (
            format!(
                "SELECT * FROM {h} x, LATERAL (SELECT q.* FROM {h} q, LATERAL (SELECT x.*) t) s"
            ),
            "a LATERAL subquery with an outer reference in a nested LATERAL join",
        ),
        (
            format!("SELECT * FROM {h} x, LATERAL (SELECT nosuch.* FROM {h} y) s"),
            "CANNOT_RESOLVE_STAR_EXPAND",
        ),
        (
            format!("SELECT * FROM {h} x WHERE EXISTS (SELECT x.* FROM {h} y)"),
            "CANNOT_RESOLVE_STAR_EXPAND",
        ),
        (
            format!("SELECT * FROM {h} x, LATERAL (SELECT x.*, count(*) AS c FROM {h} y) s"),
            "a LATERAL subquery with an outer reference in an aggregate query",
        ),
        (
            format!("SELECT * FROM {h} x, LATERAL (VALUES (1)) s(c)"),
            "a LATERAL subquery",
        ),
        (
            format!(
                "SELECT * FROM {h} x, LATERAL (SELECT y.k, count(*) AS c FROM {h} y GROUP BY y.k HAVING max(x.id) > 0) s"
            ),
            "a LATERAL subquery with an outer reference in its HAVING or ORDER BY",
        ),
        (
            format!(
                "SELECT * FROM (SELECT id AS lid, k AS lk FROM {h}) x, LATERAL (SELECT y.k FROM {h} y GROUP BY y.k, lk) s"
            ),
            "a LATERAL subquery with an outer reference in its GROUP BY",
        ),
        (
            format!(
                "SELECT * FROM {h} x WHERE EXISTS (SELECT 1 FROM {h} y, LATERAL (SELECT y.id AS v FROM {h} z WHERE z.id = x.k) s)"
            ),
            "an outer reference",
        ),
        (
            format!(
                "SELECT * FROM {h} x WHERE EXISTS (SELECT 1 FROM {h} y, LATERAL (SELECT z.id AS v FROM {h} z WHERE z.id = y.k AND z.k = x.k) s)"
            ),
            "an outer reference",
        ),
    ]
}
