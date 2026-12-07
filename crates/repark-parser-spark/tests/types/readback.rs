use repark_error::Error;
use repark_types::DataType;

use super::support::{Table, condition_text, data_type, options_for, parse_json, read, report};

const CELLS: &str = include_str!("../fixtures/readback.tsv");

#[test]
fn read_back_equals_spark_on_every_cell() {
    let table = Table::parse(CELLS);
    let mut failures = Vec::new();
    for row in &table.rows {
        let id = table.cell(row, "id");
        let text = table.cell(row, "input");
        let options = options_for(table.cell(row, "settings"));
        let ours: Result<DataType, Error> = read(table.cell(row, "form"), text, &options);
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
