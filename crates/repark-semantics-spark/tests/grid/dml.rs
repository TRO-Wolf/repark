use std::collections::BTreeMap;

use repark_connector_api::{
    Capabilities, Capability, Context, Relation, RelationName, RowIdentifier, RowMode,
    TableDescription, ViewDescription, ViewKind,
};
use repark_plan_logical::{CatalogRef, ColumnId, Expr, Node, Plan, Statement, walk};
use repark_testkit::catalog_lookup::{MemoryCatalog, Style, iceberg_metadata};
use repark_types::{DataType, Field, Schema};

use crate::composed::engine_refusal;
use crate::support::{World, bind, dml_schema, every_function, fixture};

struct Cell {
    id: String,
    statement: String,
    spark: String,
}

fn cells() -> Vec<Cell> {
    let text = std::fs::read_to_string(fixture("grid337.tsv")).unwrap();
    let mut lines = text.lines();
    assert_eq!(lines.next(), Some("cell\tlabel\tstatement\tspark"));
    lines
        .map(|line| {
            let parts: Vec<&str> = line.split('\t').collect();
            assert_eq!(parts.len(), 4, "{line}");
            Cell {
                id: parts[0].to_string(),
                statement: parts[2].to_string(),
                spark: parts[3].to_string(),
            }
        })
        .collect()
}

fn split_where(text: &str) -> (&str, Option<&str>) {
    let mut depth = 0usize;
    let mut quoted = false;
    for (at, character) in text.char_indices() {
        match character {
            '\'' => quoted = !quoted,
            '(' if !quoted => depth += 1,
            ')' if !quoted => depth = depth.saturating_sub(1),
            _ => {}
        }
        if depth == 0 && !quoted && text[at..].starts_with(" WHERE ") {
            return (&text[..at], Some(&text[at + 7..]));
        }
    }
    (text, None)
}

fn select_forms(statement: &str) -> (String, String) {
    if let Some(rest) = statement.strip_prefix("DELETE FROM ") {
        let (target, condition) = split_where(rest);
        let condition = condition.expect("a condition");
        return (
            format!("SELECT * FROM {target} WHERE {condition}"),
            format!("SELECT * FROM {target}"),
        );
    }
    let rest = statement.strip_prefix("UPDATE ").expect("DELETE or UPDATE");
    let (target, assignments) = rest.split_once(" SET ").expect("SET");
    let (assignment, condition) = split_where(assignments);
    let (column, value) = assignment.split_once(" = ").expect("one assignment");
    let condition = condition.map_or(String::new(), |c| format!(" WHERE {c}"));
    (
        format!("SELECT {value} AS {column} FROM {target}{condition}"),
        format!("SELECT * FROM {target}"),
    )
}

fn int(name: &str) -> Field {
    Field::new(name, DataType::Integer, true)
}

fn nested(name: &str, data_type: DataType) -> Field {
    Field::new(name, data_type, true)
}

fn int_map() -> DataType {
    DataType::map(DataType::string(), DataType::Integer, true)
}

fn side_schema(name: &str) -> Schema {
    let (family, number) = name.split_once('_').unwrap_or((name, ""));
    let named = format!("t_{number}");
    let pair = DataType::Struct(vec![int("k"), int("v")]);
    let st = DataType::Struct(vec![int("x")]);
    let mut fields = match family {
        "s1" => return Schema::new(vec![int("x")]),
        "sx" | "cst" | "ctn" => vec![int("x"), int("y"), int("k")],
        _ => vec![int("k"), int("y"), int("v")],
    };
    match family {
        "cst" => fields.push(nested("st", st)),
        "ctn" => fields.push(nested(&named, DataType::Struct(vec![nested("st", st)]))),
        "ss" => fields.push(nested(&named, pair)),
        "sa" => fields.push(nested("a", pair)),
        "sc" => fields.push(int(&named)),
        "sm" => fields.push(nested(&named, int_map())),
        "smm" => fields.push(nested("m", int_map())),
        _ => {}
    }
    Schema::new(fields)
}

fn target_schema(statement: &str) -> Schema {
    let mut fields = dml_schema().fields().to_vec();
    if statement.contains("st.") {
        let st = DataType::Struct(vec![int("x"), int("k")]);
        fields.push(nested("st", st));
    }
    if statement.contains("m['") {
        fields.push(nested("m", int_map()));
    }
    Schema::new(fields)
}

fn spark_world(statement: &str) -> World {
    let mut catalog = MemoryCatalog::new();
    catalog.catalog("spark_catalog", Style::Session, &[&["default"]]);
    catalog.catalog("ice", Style::Iceberg, &[&["ns"], &["ns2"]]);
    let mut words: Vec<&str> = statement
        .split(|c: char| c.is_whitespace() || c == '(' || c == ')')
        .collect();
    words.push("ice.ns.sv");
    let mut made: Vec<String> = Vec::new();
    for (at, word) in words.iter().enumerate() {
        let (namespace, rest) = match word.strip_prefix("ice.ns.") {
            Some(rest) => ("ns", rest),
            None => match word.strip_prefix("ice.ns2.") {
                Some(rest) => ("ns2", rest),
                None => ("", *word),
            },
        };
        let name = rest.split('.').next().unwrap_or(rest);
        let viewed =
            namespace.is_empty() && at > 0 && words[at - 1] == "FROM" && name.starts_with("t_");
        let key = format!("{namespace}.{name}");
        if made.contains(&key) || (namespace.is_empty() && !viewed) {
            continue;
        }
        made.push(key);
        if viewed {
            let view = ViewDescription::new(
                RelationName::session(&[], name),
                ViewKind::Temporary,
                "SELECT * FROM ice.ns.sv",
                ("spark_catalog", &["default"]),
                side_schema("sv"),
            );
            catalog.temporary(Relation::View(view)).unwrap();
            continue;
        }
        let schema = if namespace == "ns" && name.starts_with("t_") {
            target_schema(statement)
        } else {
            side_schema(name)
        };
        let mut table = TableDescription::new(
            RelationName::named("ice", &[namespace], name),
            &format!("uuid-{namespace}-{name}"),
            schema,
        );
        table.metadata = Schema::new(iceberg_metadata());
        table.row_id = Some(RowIdentifier {
            columns: vec![0, 1],
        });
        table.capabilities = Capabilities::new([
            Capability::Read,
            Capability::Delete(RowMode::CopyOnWrite),
            Capability::Update(RowMode::CopyOnWrite),
        ])
        .unwrap();
        catalog.table(table, 0).unwrap();
    }
    World {
        catalog,
        context: Context::spark(&["ice"]),
    }
}

fn spark_outer() -> BTreeMap<String, (String, String)> {
    let text = std::fs::read_to_string(fixture("grid337.outer.tsv")).unwrap();
    let mut lines = text.lines();
    assert_eq!(lines.next(), Some("cell\tspark\touter"));
    lines
        .map(|line| {
            let parts: Vec<&str> = line.split('\t').collect();
            assert_eq!(parts.len(), 3, "{line}");
            let answer = (parts[1].to_string(), parts[2].to_string());
            (parts[0].to_string(), answer)
        })
        .collect()
}

fn outer_columns(statement: &Statement) -> String {
    let mut read: Vec<(ColumnId, String)> = Vec::new();
    let mut outer = Vec::new();
    walk(statement, &mut |node| match node {
        Node::Scan(scan) | Node::Plan(Plan::Scan(scan)) => {
            let catalog = match &scan.table.catalog {
                CatalogRef::Named(name) => name.as_str(),
                CatalogRef::Session => "spark_catalog",
            };
            let table = format!("{catalog}.{}", scan.table.name.join("."));
            read.extend(scan.columns.iter().map(|scanned| {
                let column = &scanned.column;
                (column.id, format!("{table}.{}", column.label))
            }));
        }
        Node::Expr(Expr::Outer(reference)) => outer.push(reference.id),
        Node::Plan(_) | Node::Expr(_) => {}
    });
    let mut columns: Vec<String> = outer
        .iter()
        .map(|id| {
            read.iter()
                .find(|(held, _)| held == id)
                .map_or_else(|| format!("{id:?}"), |(_, name)| name.clone())
        })
        .collect();
    columns.sort();
    columns.dedup();
    if columns.is_empty() {
        return "-".to_string();
    }
    columns.join(",")
}

fn target_of(statement: &Statement) -> String {
    let targets = statement.targets();
    let [target] = targets.as_slice() else {
        return "no single target".to_string();
    };
    let rows = target.row_ids().count();
    format!("{}:{rows}", target.table.name.join("."))
}

#[test]
fn the_337_cells_bind_in_full_or_stop_at_their_subquery() {
    let lookup = every_function();
    let spark = spark_outer();
    let mut compared = 0;
    let mut refusals = 0;
    let mut stopped = 0;
    let mut off = Vec::new();
    let mut refused: BTreeMap<String, usize> = BTreeMap::new();
    for cell in cells() {
        let (answer, columns) = &spark[&cell.id];
        let spark_condition = cell.spark.strip_prefix("refuse:");
        assert_eq!(
            answer.strip_prefix("refused "),
            spark_condition,
            "{}",
            cell.id
        );
        let (_, outer) = select_forms(&cell.statement);
        let select = cell.statement.clone();
        let world = spark_world(&cell.statement);
        let wanted_target = format!("ns.t_{}:1", cell.id);
        match bind(&world, &select, false, &lookup) {
            Ok(bound) if spark_condition.is_none() => {
                let engine = outer_columns(&bound);
                let kind = bound.kind().name();
                let expected = if select.starts_with("DELETE") {
                    "Delete"
                } else {
                    "Update"
                };
                if target_of(&bound) != wanted_target || kind != expected {
                    off.push(format!(
                        "{}: {kind} of {} : {select}",
                        cell.id,
                        target_of(&bound)
                    ));
                } else if engine == *columns {
                    compared += 1;
                } else {
                    off.push(format!(
                        "{}: outer [{engine}] where Spark reads [{columns}]: {select}",
                        cell.id
                    ));
                }
            }
            Err(error) if spark_condition == Some(error.condition().name()) => refusals += 1,
            Err(error) if select.contains("(SELECT") => {
                if bind(&world, &outer, false, &lookup).is_ok() {
                    stopped += 1;
                    *refused.entry(engine_refusal(&error)).or_default() += 1;
                } else {
                    off.push(format!(
                        "{}: the outer statement does not bind: {outer}",
                        cell.id
                    ));
                }
            }
            Ok(_) => off.push(format!(
                "{}: bound, Spark {}: {select}",
                cell.id, cell.spark
            )),
            Err(error) => off.push(format!(
                "{}: {} where Spark {}: {select}",
                cell.id,
                error.message(),
                cell.spark
            )),
        }
    }
    eprintln!(
        "337 cells: outer references equal to Spark's {compared}, Spark's refusal {refusals}, \
         outer bound and subquery for A4 {stopped}"
    );
    assert!(off.is_empty(), "{}", off.join("\n"));
    assert_eq!((compared, refusals, stopped), (302, 31, 4));
    let refused: Vec<(&str, usize)> = refused.iter().map(|(k, v)| (k.as_str(), *v)).collect();
    assert_eq!(
        refused,
        vec![
            (
                "not yet: a scalar, EXISTS or IN subquery with an outer reference in its FROM",
                2
            ),
            ("not yet: an outer reference", 2)
        ]
    );
}
