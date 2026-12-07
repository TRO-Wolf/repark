use std::collections::HashMap;

use repark_types::DataType;

use crate::support::{Table, data_type, parse_json, report};

const TYPES: &str = include_str!("../fixtures/equality_types.tsv");
const CELLS: &str = include_str!("../fixtures/equality.tsv");

#[test]
fn named_comparisons_agree_with_spark_on_every_cell() {
    let types_table = Table::parse(TYPES);
    let types: HashMap<String, DataType> = types_table
        .rows
        .iter()
        .map(|r| {
            let index = types_table.cell(r, "index").to_string();
            (index, data_type(&parse_json(types_table.cell(r, "type"))))
        })
        .collect();
    let table = Table::parse(CELLS);
    let mut failures = Vec::new();
    let mut checked = 0;
    for row in &table.rows {
        let a = &types[table.cell(row, "left")];
        let b = &types[table.cell(row, "right")];
        let case_sensitive = table.cell(row, "settings").contains("caseSensitive=true");
        let ours: [(&str, bool); 7] = [
            ("equals", a.equals_ignore_field_ids(b)),
            ("sameType", a.same_type(b, case_sensitive)),
            ("equalsIgnoreNullability", a.equals_ignore_nullability(b)),
            (
                "equalsIgnoreCaseAndNullability",
                a.equals_ignore_case_and_nullability(b),
            ),
            ("equalsStructurally", a.equals_structurally(b, false)),
            (
                "equalsStructurallyIgnoreNullability",
                a.equals_structurally(b, true),
            ),
            (
                "equalsIgnoreCompatibleNullability",
                a.equals_ignore_compatible_nullability(b),
            ),
        ];
        for (name, value) in ours {
            let spark = table.cell(row, name);
            if spark.is_empty() {
                continue;
            }
            checked += 1;
            if spark != value.to_string() {
                failures.push(format!(
                    "{} {name}: ours {value} spark {spark}",
                    table.cell(row, "id")
                ));
            }
        }
    }
    report("named comparisons", checked, &failures);
}
