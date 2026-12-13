use repark_error::Error;
use repark_parser_spark::ParseOptions;
use repark_types::DataType;

use super::support::{Table, condition_text, read, report};

const READER: &str = include_str!("../fixtures/reader_grid.tsv");
const LETTERS: &str = include_str!("../fixtures/identifier_letters.tsv");

fn shown(result: &Result<DataType, Error>) -> String {
    match result {
        Ok(t) => format!("{}\u{1f}{}", t.sql(), t.catalog_string()),
        Err(e) => condition_text(e),
    }
}

fn form(name: &str) -> &str {
    match name {
        "data_type" | "table_schema" => name,
        _ => "from_ddl",
    }
}

#[test]
fn reader_grid_equals_spark_on_every_cell() {
    let table = Table::parse(READER);
    let options = ParseOptions::default();
    let mut failures = Vec::new();
    for row in &table.rows {
        let text = table.cell(row, "input");
        let ours = shown(&read(form(table.cell(row, "form")), text, &options));
        if ours != table.cell(row, "result") {
            failures.push(format!(
                "{} {} {} {text:?} ours {ours} spark {}",
                table.cell(row, "id"),
                table.cell(row, "finding"),
                table.cell(row, "form"),
                table.cell(row, "result")
            ));
        }
    }
    report("reader grid", table.rows.len(), &failures);
}

#[test]
fn identifier_letters_equal_spark_on_every_cell() {
    let table = Table::parse(LETTERS);
    let options = ParseOptions::default();
    let mut failures = Vec::new();
    for row in &table.rows {
        let code: u32 = table.cell(row, "code").parse().expect("code point");
        let letter = char::from_u32(code).expect("char");
        let ours = shown(&read(
            "data_type",
            &format!("struct<a{letter}:int>"),
            &options,
        ));
        if ours != table.cell(row, "result") {
            failures.push(format!(
                "{} {code:x} ours {ours} spark {}",
                table.cell(row, "id"),
                table.cell(row, "result")
            ));
        }
    }
    report("identifier letters", table.rows.len(), &failures);
}
