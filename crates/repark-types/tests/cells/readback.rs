use repark_error::{Condition, Error};
use repark_types::{DataType, parse_data_type, parse_ddl, parse_table_schema};

use crate::support::{Table, data_type, options_for, parse_json, report};

const CELLS: &str = include_str!("../fixtures/readback.tsv");

fn condition_text(error: &Error) -> String {
    match error.condition() {
        Condition::ReparkTypeIntegerOutOfRange => "PY:NumberFormatException".to_string(),
        other => other.name().to_string(),
    }
}

#[test]
fn read_back_equals_spark_on_every_cell() {
    let table = Table::parse(CELLS);
    let mut failures = Vec::new();
    for row in &table.rows {
        let id = table.cell(row, "id");
        let text = table.cell(row, "input");
        let options = options_for(table.cell(row, "settings"));
        let ours: Result<DataType, Error> = match table.cell(row, "form") {
            "data_type" => parse_data_type(text, options),
            "table_schema" => parse_table_schema(text, options).map(|s| s.to_struct()),
            "from_ddl" => parse_ddl(text, options),
            other => panic!("form {other}"),
        };
        let expected = table.cell(row, "result");
        let agrees = match (table.cell(row, "status"), &ours) {
            ("ok", Ok(found)) => found.equals_exact(&data_type(&parse_json(expected))),
            ("error", Err(error)) => condition_text(error) == expected,
            _ => false,
        };
        if !agrees {
            let shown = match &ours {
                Ok(t) => t.sql(),
                Err(e) => e.to_string(),
            };
            failures.push(format!("{id} {text:?} ours {shown} spark {expected}"));
        }
    }
    report("read-back", table.rows.len(), &failures);
}
