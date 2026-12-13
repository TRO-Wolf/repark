use std::collections::BTreeMap;

use repark_error::text::{print_value, read_value, unescape};
use repark_parser_spark::{ParseOptions, parse_data_type};
use repark_types::DataType;

use crate::typetext::parse_type;

pub struct Table {
    pub header: Vec<String>,
    pub rows: Vec<Vec<String>>,
}

impl Table {
    pub fn read(text: &str) -> Table {
        let mut lines = text.lines();
        let header: Vec<String> = lines
            .next()
            .expect("a header row")
            .split('\t')
            .map(str::to_string)
            .collect();
        let rows = lines
            .map(|line| {
                line.split('\t')
                    .map(|field| unescape(field).expect("a well-formed escape"))
                    .collect()
            })
            .collect();
        Table { header, rows }
    }

    pub fn column(&self, name: &str) -> usize {
        self.header
            .iter()
            .position(|known| known == name)
            .unwrap_or_else(|| panic!("no column {name}"))
    }
}

pub fn ty(text: &str) -> DataType {
    parse_type(text).unwrap_or_else(|error| panic!("{text}: {error}"))
}

pub struct Columns(pub BTreeMap<String, (DataType, bool)>);

impl Columns {
    pub fn read() -> Columns {
        let table = Table::read(include_str!("../fixtures/columns.tsv"));
        Columns(
            table
                .rows
                .iter()
                .map(|row| (row[0].clone(), (ty(&row[1]), row[2] == "null")))
                .collect(),
        )
    }
}

pub fn read_type(text: &str) -> Result<DataType, String> {
    let written = parse_data_type(text, &ParseOptions::default())
        .map_err(|error| format!("{text}: {error}"))?;
    read_value::<DataType>(&print_value(&written).expect("a stored text"))
        .map_err(|error| format!("{text}: {error}"))
}
