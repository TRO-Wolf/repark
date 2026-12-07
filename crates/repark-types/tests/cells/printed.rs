use crate::support::{Table, data_type, parse_json, report};

const CELLS: &str = include_str!("../fixtures/printed.tsv");

#[test]
fn printed_forms_equal_spark_on_every_cell() {
    let table = Table::parse(CELLS);
    let mut failures = Vec::new();
    for row in &table.rows {
        let id = table.cell(row, "id");
        let parsed = data_type(&parse_json(table.cell(row, "input")));
        let simple = table.cell(row, "simple_string");
        let catalog = match table.cell(row, "catalog_string") {
            "=" => simple,
            other => other,
        };
        let checks = [
            ("simple_string", parsed.simple_string(), simple),
            ("catalog_string", parsed.catalog_string(), catalog),
            ("sql", parsed.sql(), table.cell(row, "sql")),
            (
                "type_name",
                parsed.type_name(),
                table.cell(row, "type_name"),
            ),
        ];
        for (form, ours, spark) in checks {
            if ours != spark {
                failures.push(format!("{id} {form}: ours {ours} spark {spark}"));
            }
        }
    }
    report("printed forms", table.rows.len() * 4, &failures);
}
