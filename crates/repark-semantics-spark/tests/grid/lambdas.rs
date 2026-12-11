use std::cmp::Ordering;
use std::panic::{AssertUnwindSafe, catch_unwind};

use repark_connector_api::{Context, RelationName, TableDescription};
use repark_plan_logical::{
    ColumnId, Expr, Lambda, Plan, ProjectItem, SortKey, Statement, Subquery, SubqueryKind,
};
use repark_testkit::catalog_lookup::{MemoryCatalog, Style, iceberg_metadata};
use repark_types::{DataType, Field, Scalar, Schema};

use crate::support::{World, bind, every_function, fixture, is_not_yet};

mod lateral;
mod subqueries;

#[derive(Clone, Debug, PartialEq, PartialOrd)]
enum Value {
    Null,
    Bool(bool),
    Int(i64),
    Text(String),
    List(Vec<Value>),
    Map(Vec<(Value, Value)>),
    Struct(Vec<(String, Value)>),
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
            (
                "p",
                lateral::structs(&[Some((1, Some("a"))), Some((2, Some("b")))]),
            ),
            ("j", text("{\"f1\":\"a\",\"f2\":\"1\"}")),
        ],
        vec![
            ("id", Value::Int(2)),
            ("a", ints(&[Some(4), None])),
            ("b", ints(&[None])),
            ("m", pairs(&[("c", None)])),
            ("n", pairs(&[])),
            ("s", Value::Null),
            ("k", Value::Int(2)),
            ("p", lateral::structs(&[None, Some((4, None))])),
            ("j", text("{\"f1\":\"b\"}")),
        ],
        vec![
            ("id", Value::Int(3)),
            ("a", Value::Null),
            ("b", ints(&[])),
            ("m", Value::Null),
            ("n", Value::Null),
            ("s", text("y")),
            ("k", Value::Null),
            ("p", Value::Null),
            ("j", Value::Null),
        ],
        vec![
            ("id", Value::Int(4)),
            ("a", ints(&[])),
            ("b", ints(&[Some(5), Some(6), Some(7)])),
            ("m", pairs(&[])),
            ("n", pairs(&[("z", Some(1))])),
            ("s", text("z")),
            ("k", Value::Int(0)),
            ("p", Value::List(Vec::new())),
            ("j", text("oops")),
        ],
    ]
}

fn scanned(name: &[String]) -> Vec<Named> {
    if name.last().is_some_and(|last| last == "t") {
        return vec![vec![("k", Value::Int(1))], vec![("k", Value::Int(2))]];
    }
    input()
}

fn table() -> World {
    let mut catalog = MemoryCatalog::new();
    catalog.catalog("spark_catalog", Style::Session, &[&["default"]]);
    catalog.catalog("ice", Style::Iceberg, &[&["ns"]]);
    let field = |name: &str, data_type: DataType| Field::new(name, data_type, true);
    let ints = DataType::array(DataType::Integer, true);
    let map = DataType::map(DataType::string(), DataType::Integer, true);
    let pairs = DataType::Struct(vec![
        field("x", DataType::Integer),
        field("y", DataType::string()),
    ]);
    let schema = Schema::new(vec![
        field("id", DataType::Integer),
        field("a", ints.clone()),
        field("b", ints),
        field("m", map.clone()),
        field("n", map),
        field("s", DataType::string()),
        field("k", DataType::Integer),
        field("p", DataType::array(pairs, true)),
        field("j", DataType::string()),
    ]);
    let mut table =
        TableDescription::new(RelationName::named("ice", &["ns"], "h"), "uuid-h", schema);
    table.metadata = Schema::new(iceberg_metadata());
    catalog.table(table, 0).unwrap();
    let keys = Schema::new(vec![field("k", DataType::Integer)]);
    let mut keyed = TableDescription::new(RelationName::named("ice", &["ns"], "t"), "uuid-t", keys);
    keyed.metadata = Schema::new(iceberg_metadata());
    catalog.table(keyed, 0).unwrap();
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
        Scalar::Short(number) => Value::Int(i64::from(*number)),
        Scalar::Byte(number) => Value::Int(i64::from(*number)),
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

fn joined(values: &[Value]) -> Value {
    let mut out = String::new();
    for value in values {
        match value {
            Value::Text(text) => out.push_str(text),
            Value::Null => return Value::Null,
            other => panic!("no concat over {other:?}"),
        }
    }
    Value::Text(out)
}

fn cast(value: Value, target: &DataType) -> Value {
    let integral = matches!(
        target,
        DataType::Integer | DataType::Long | DataType::Short | DataType::Byte
    );
    match (value, target) {
        (Value::List(items), DataType::Array { element, .. }) => {
            Value::List(items.into_iter().map(|item| cast(item, element)).collect())
        }
        (Value::Map(entries), DataType::Map { key, value, .. }) => Value::Map(
            entries
                .into_iter()
                .map(|(at, found)| (cast(at, key), cast(found, value)))
                .collect(),
        ),
        (Value::Int(number), DataType::String(_)) => Value::Text(number.to_string()),
        (Value::Bool(flag), DataType::String(_)) => Value::Text(flag.to_string()),
        (Value::Text(text), _) if integral => text.trim().parse().map_or(Value::Null, Value::Int),
        (Value::Text(text), DataType::Boolean) => match text.trim().to_lowercase().as_str() {
            "true" => Value::Bool(true),
            "false" => Value::Bool(false),
            _ => Value::Null,
        },
        (Value::Int(number), DataType::Boolean) => Value::Bool(number != 0),
        (Value::Bool(flag), _) if integral => Value::Int(i64::from(flag)),
        (Value::Int(number), DataType::Integer) => {
            Value::Int(i64::from(i32::try_from(number).expect("an INT overflow")))
        }
        (same, _) => same,
    }
}

fn call(name: &str, values: Vec<Value>) -> Value {
    match (name, values.as_slice()) {
        ("array", _) => Value::List(values),
        ("map", _) => Value::Map(
            values
                .chunks(2)
                .map(|pair| (pair[0].clone(), pair[1].clone()))
                .collect(),
        ),
        ("concat", _) => joined(&values),
        ("map_keys" | "map_values", [Value::Map(entries)]) => Value::List(
            entries
                .iter()
                .map(|(key, found)| if name == "map_keys" { key } else { found }.clone())
                .collect(),
        ),
        ("isnull", [value]) => Value::Bool(*value == Value::Null),
        ("<=>", [left, right]) => Value::Bool(left == right),
        ("or", _) => logic(&values, true),
        ("isnotnull", [value]) => Value::Bool(*value != Value::Null),
        ("coalesce", _) => values
            .iter()
            .find(|value| **value != Value::Null)
            .cloned()
            .unwrap_or(Value::Null),
        (_, [Value::Null] | [Value::Null, _] | [_, Value::Null]) => Value::Null,
        ("not", [Value::Bool(value)]) => Value::Bool(!value),
        ("+", [Value::Int(left), Value::Int(right)]) => Value::Int(left + right),
        ("-", [Value::Int(left), Value::Int(right)]) => Value::Int(left - right),
        ("*", [Value::Int(left), Value::Int(right)]) => Value::Int(left * right),
        ("=" | "==", [left, right]) => Value::Bool(left == right),
        ("and", [left, right]) => {
            Value::Bool(*left == Value::Bool(true) && *right == Value::Bool(true))
        }
        (">", [left, right]) => Value::Bool(left > right),
        ("<", [left, right]) => Value::Bool(left < right),
        (">=", [left, right]) => Value::Bool(left >= right),
        ("<=", [left, right]) => Value::Bool(left <= right),
        ("upper", [Value::Text(text)]) => Value::Text(text.to_uppercase()),
        ("size", [Value::List(items)]) => Value::Int(i64::try_from(items.len()).unwrap()),
        _ => panic!("no evaluation for {name} over {values:?}"),
    }
}

type Run<'a> = &'a dyn Fn(&Lambda, Vec<Value>) -> Value;

fn apply(lambda: &Lambda, values: Vec<Value>, row: &Row, scope: &[(ColumnId, Value)]) -> Value {
    let mut inner = scope.to_vec();
    inner.extend(
        lambda
            .parameters
            .iter()
            .map(|parameter| parameter.id)
            .zip(values),
    );
    eval(&lambda.body, row, &inner)
}

fn elements(name: &str, items: &[Value], lambda: &Lambda, run: Run<'_>) -> Value {
    let mut answers = Vec::with_capacity(items.len());
    for (at, item) in items.iter().enumerate() {
        let mut given = vec![item.clone()];
        if lambda.parameters.len() == 2 {
            given.push(Value::Int(i64::try_from(at).unwrap()));
        }
        answers.push(run(lambda, given));
    }
    match name {
        "transform" => Value::List(answers),
        "filter" => Value::List(
            items
                .iter()
                .zip(answers)
                .filter(|(_, kept)| *kept == Value::Bool(true))
                .map(|(item, _)| item.clone())
                .collect(),
        ),
        "exists" => logic(&answers, true),
        "forall" => logic(&answers, false),
        other => panic!("no evaluation for the higher-order function {other}"),
    }
}

fn fold(items: &[Value], zero: &Value, lambdas: &[&Lambda], run: Run<'_>) -> Value {
    let mut accumulator = zero.clone();
    for item in items {
        accumulator = run(lambdas[0], vec![accumulator, item.clone()]);
    }
    match lambdas.get(1) {
        Some(finish) => run(finish, vec![accumulator]),
        None => accumulator,
    }
}

fn zipped(left: &[Value], right: &[Value], lambda: &Lambda, run: Run<'_>) -> Value {
    let at = |items: &[Value], index: usize| items.get(index).cloned().unwrap_or(Value::Null);
    Value::List(
        (0..left.len().max(right.len()))
            .map(|index| run(lambda, vec![at(left, index), at(right, index)]))
            .collect(),
    )
}

fn entries(name: &str, found: &[(Value, Value)], lambda: &Lambda, run: Run<'_>) -> Value {
    let mut out: Vec<(Value, Value)> = Vec::with_capacity(found.len());
    for (key, value) in found {
        let answer = run(lambda, vec![key.clone(), value.clone()]);
        match name {
            "map_filter" if answer == Value::Bool(true) => out.push((key.clone(), value.clone())),
            "map_filter" => {}
            "transform_values" => out.push((key.clone(), answer)),
            _ if answer == Value::Null || out.iter().any(|(seen, _)| *seen == answer) => {
                panic!("a NULL or duplicate map key")
            }
            _ => out.push((answer, value.clone())),
        }
    }
    Value::Map(out)
}

fn merged(
    left: &[(Value, Value)],
    right: &[(Value, Value)],
    lambda: &Lambda,
    run: Run<'_>,
) -> Value {
    let find = |entries: &[(Value, Value)], key: &Value| {
        entries
            .iter()
            .find(|(at, _)| at == key)
            .map_or(Value::Null, |(_, value)| value.clone())
    };
    let mut keys: Vec<Value> = left.iter().map(|(key, _)| key.clone()).collect();
    for (key, _) in right {
        if !keys.contains(key) {
            keys.push(key.clone());
        }
    }
    Value::Map(
        keys.into_iter()
            .map(|key| {
                let given = vec![key.clone(), find(left, &key), find(right, &key)];
                (key, run(lambda, given))
            })
            .collect(),
    )
}

fn sorted(items: &[Value], lambda: &Lambda, run: Run<'_>) -> Value {
    let mut out = items.to_vec();
    out.sort_by(
        |left, right| match run(lambda, vec![left.clone(), right.clone()]) {
            Value::Int(order) => order.cmp(&0),
            other => panic!("a comparator gave {other:?}"),
        },
    );
    Value::List(out)
}

fn higher(name: &str, arguments: &[Expr], row: &Row, scope: &[(ColumnId, Value)]) -> Value {
    let mut values = Vec::new();
    let mut lambdas = Vec::new();
    for argument in arguments {
        match argument {
            Expr::Lambda(lambda) => lambdas.push(lambda),
            other => values.push(eval(other, row, scope)),
        }
    }
    let run = |lambda: &Lambda, given: Vec<Value>| apply(lambda, given, row, scope);
    match (name, values.as_slice(), lambdas.as_slice()) {
        ("aggregate" | "reduce", [Value::List(items), zero], _) => {
            fold(items, zero, &lambdas, &run)
        }
        ("zip_with", [Value::List(left), Value::List(right)], [lambda]) => {
            zipped(left, right, lambda, &run)
        }
        ("map_zip_with", [Value::Map(left), Value::Map(right)], [lambda]) => {
            merged(left, right, lambda, &run)
        }
        ("array_sort", [Value::List(items)], [lambda]) => sorted(items, lambda, &run),
        (_, [Value::Map(found)], [lambda]) => entries(name, found, lambda, &run),
        (_, [Value::List(items)], [lambda]) => elements(name, items, lambda, &run),
        (_, found, _) if found.contains(&Value::Null) => Value::Null,
        _ => panic!("no evaluation for {name} over {values:?}"),
    }
}

fn eval(expr: &Expr, row: &Row, scope: &[(ColumnId, Value)]) -> Value {
    match expr {
        Expr::Column(found) => get(row, found.id),
        Expr::Variable(found) => get(scope, found.id),
        Expr::Literal(value) => scalar(value),
        Expr::Cast(found) => cast(eval(&found.input, row, scope), &found.data_type),
        Expr::Call(found) => {
            let name = found.signature.id().name();
            if matches!(name, "struct" | "named_struct") {
                return lateral::built(expr, eval_all(&found.arguments, row, scope));
            }
            if found
                .arguments
                .iter()
                .any(|argument| matches!(argument, Expr::Lambda(_)))
            {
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
        Expr::Outer(found) => get(scope, found.id),
        Expr::Element(found) => match eval(&found.input, row, scope) {
            Value::Map(pairs) => {
                let key = eval(&found.key, row, scope);
                pairs
                    .into_iter()
                    .find(|(at, _)| *at == key)
                    .map_or(Value::Null, |(_, value)| value)
            }
            Value::Null => Value::Null,
            _ => panic!("no evaluation for this element access"),
        },
        Expr::Subquery(found) => subquery(found, row, scope),
        Expr::Field(_) | Expr::Lambda(_) => panic!("no evaluation for this expression kind"),
    }
}

fn subquery(found: &Subquery, row: &Row, scope: &[(ColumnId, Value)]) -> Value {
    let mut outer = row.clone();
    outer.extend(scope.iter().cloned());
    let ids: Vec<ColumnId> = found.plan.shows().iter().map(|shown| shown.id).collect();
    let rows = within(&found.plan, &outer);
    match &found.kind {
        SubqueryKind::Exists => Value::Bool(!rows.is_empty()),
        SubqueryKind::Scalar => match rows.as_slice() {
            [] => Value::Null,
            [one] => get(one, ids[0]),
            _ => panic!("a scalar subquery gave more than one row"),
        },
        SubqueryKind::In { values } => {
            let wanted = eval_all(values, row, scope);
            let mut unknown = false;
            for inner in &rows {
                let pairs: Vec<(Value, Value)> = wanted
                    .iter()
                    .zip(&ids)
                    .map(|(value, id)| (value.clone(), get(inner, *id)))
                    .collect();
                let unequal = pairs.iter().any(|(value, other)| {
                    *value != Value::Null && *other != Value::Null && value != other
                });
                if unequal {
                    continue;
                }
                if pairs
                    .iter()
                    .all(|(value, other)| *value != Value::Null && *other != Value::Null)
                {
                    return Value::Bool(true);
                }
                unknown = true;
            }
            if unknown {
                Value::Null
            } else {
                Value::Bool(false)
            }
        }
        SubqueryKind::Quantified { .. } => panic!("no evaluation for a quantified subquery"),
    }
}

fn eval_all(arguments: &[Expr], row: &Row, scope: &[(ColumnId, Value)]) -> Vec<Value> {
    arguments
        .iter()
        .map(|argument| eval(argument, row, scope))
        .collect()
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
    within(plan, &Vec::new())
}

fn within(plan: &Plan, outer: &Row) -> Vec<Row> {
    match plan {
        Plan::Scan(scan) => scanned(&scan.table.name)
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
        Plan::Project(node) => within(&node.input, outer)
            .iter()
            .map(|row| {
                node.items
                    .iter()
                    .map(|item| match item {
                        ProjectItem::Keep(kept) => (kept.id, get(row, kept.id)),
                        ProjectItem::Define(definition) => {
                            (definition.column.id, eval(&definition.value, row, outer))
                        }
                    })
                    .collect()
            })
            .collect(),
        Plan::Filter(node) => within(&node.input, outer)
            .into_iter()
            .filter(|row| eval(&node.condition, row, outer) == Value::Bool(true))
            .collect(),
        Plan::Sort(node) => {
            let mut rows = within(&node.input, outer);
            rows.sort_by(|left, right| ordered(&node.keys, left, right));
            rows
        }
        Plan::Generate(node) => lateral::generated(node, within(&node.input, outer), outer),
        Plan::Join(node) => lateral::joined(
            node,
            within(&node.left, outer),
            &within(&node.right, outer),
            outer,
        ),
        Plan::DependentJoin(node) => lateral::dependent(node, within(&node.outer, outer), outer),
        Plan::Aggregate(node) => lateral::aggregated(node, within(&node.input, outer), outer),
        Plan::Limit(node) => within(&node.input, outer)
            .into_iter()
            .skip(usize::try_from(node.offset).unwrap())
            .take(
                node.fetch
                    .map_or(usize::MAX, |fetch| usize::try_from(fetch).unwrap()),
            )
            .collect(),
        Plan::SetOperation(node) => lateral::combined(
            node,
            node.inputs
                .iter()
                .map(|input| {
                    let ids = input.shows().iter().map(|shown| shown.id).collect();
                    (ids, within(input, outer))
                })
                .collect(),
        ),
        Plan::Window(_) => panic!("no evaluation for this plan node"),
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
        Value::Struct(fields) => format!(
            "Row({})",
            fields
                .iter()
                .map(|(name, value)| format!("{name}={}", shown(value)))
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
        DataType::Struct(fields) => format!(
            "struct<{}>",
            fields
                .iter()
                .map(|field| format!(
                    "{}:{}",
                    field.name(),
                    typed(field.data_type(), field.nullable())
                ))
                .collect::<Vec<_>>()
                .join(",")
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
    checked_in("lambdas.rows.tsv", prefixes, expected_rows)
}

fn checked_in(file: &str, prefixes: &[char], expected_rows: bool) -> Vec<String> {
    let lookup = every_function();
    let world = table();
    let cells = std::fs::read_to_string(fixture(file)).unwrap();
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
fn an_aggregate_or_reduce_lambda_binds_to_sparks_names_types_and_rows() {
    let wrong = checked(&['G'], true);
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn a_zip_with_lambda_binds_to_sparks_names_types_and_rows() {
    let wrong = checked(&['Z'], true);
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn a_map_function_lambda_binds_to_sparks_names_types_and_rows() {
    let wrong = checked(&['M'], true);
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn an_array_sort_comparator_binds_to_sparks_names_types_and_rows() {
    let wrong = checked(&['S'], true);
    assert!(wrong.is_empty(), "{wrong:#?}");
}

#[test]
fn a_higher_order_call_spark_refuses_or_fails_late_gives_sparks_answer_or_falls_back_by_name() {
    let wrong = checked(&['G', 'Z', 'M', 'S'], false);
    assert!(wrong.is_empty(), "{wrong:#?}");
}

fn parameters(expr: &Expr, out: &mut Vec<String>) {
    match expr {
        Expr::Lambda(lambda) => {
            let shown: Vec<String> = lambda
                .parameters
                .iter()
                .map(|parameter| typed(&parameter.data_type, parameter.nullable))
                .collect();
            out.push(shown.join("|"));
            parameters(&lambda.body, out);
        }
        Expr::Call(found) => {
            for argument in &found.arguments {
                parameters(argument, out);
            }
        }
        Expr::Cast(found) => parameters(&found.input, out),
        Expr::Column(_)
        | Expr::Variable(_)
        | Expr::Literal(_)
        | Expr::Case(_)
        | Expr::Outer(_)
        | Expr::Field(_)
        | Expr::Element(_)
        | Expr::Subquery(_) => {}
    }
}

#[test]
fn a_lambdas_parameters_take_sparks_types_and_nullability() {
    let lookup = every_function();
    let world = table();
    let cases = [
        (
            "SELECT aggregate(array(1, CAST(NULL AS INT)), 0L, (acc, x) -> acc, acc -> acc) AS r",
            "bigint|int ; bigint",
        ),
        (
            "SELECT aggregate(array(1, 2), 0, (acc, x) -> acc) AS r",
            "int|int not null",
        ),
        (
            "SELECT zip_with(array(1), array('a'), (x, y) -> x) AS r",
            "int|string",
        ),
        (
            "SELECT map_filter(map('a', CAST(NULL AS INT)), (k, v) -> true) AS r",
            "string not null|int",
        ),
        (
            "SELECT transform_keys(map(1, 'a'), (k, v) -> k) AS r",
            "int not null|string not null",
        ),
        (
            "SELECT transform_values(map('a', 1), (k, v) -> v) AS r",
            "string not null|int not null",
        ),
        (
            "SELECT map_zip_with(map('a', 1), map('a', 'x'), (k, v1, v2) -> v1) AS r",
            "string not null|int|string",
        ),
        (
            "SELECT array_sort(array(3, CAST(NULL AS INT)), (l, r) -> 0) AS r",
            "int|int",
        ),
        (
            "SELECT array_sort(array(3, 1), (l, r) -> 0) AS r",
            "int not null|int not null",
        ),
    ];
    let mut wrong = Vec::new();
    for (text, wanted) in cases {
        let Ok(Statement::Query(query)) = bind(&world, text, false, &lookup) else {
            wrong.push(format!("{text}: does not bind"));
            continue;
        };
        let Plan::Project(node) = &query.input else {
            panic!("{text}: not a projection");
        };
        let mut found = Vec::new();
        for item in &node.items {
            if let ProjectItem::Define(definition) = item {
                parameters(&definition.value, &mut found);
            }
        }
        let found = found.join(" ; ");
        if found != wanted {
            wrong.push(format!("{text}: {found} where {wanted}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}
