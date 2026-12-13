use std::fmt;

use repark_types::DataType;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ColumnId(u64);

impl ColumnId {
    #[must_use]
    pub fn new(value: u64) -> Self {
        Self(value)
    }

    #[must_use]
    pub fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Display for ColumnId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "#{}", self.0)
    }
}

#[derive(Debug, Default)]
pub struct Ids {
    next: u64,
}

impl Ids {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    #[must_use]
    pub fn starting_at(next: u64) -> Self {
        Self { next }
    }

    pub fn mint(&mut self) -> ColumnId {
        let id = ColumnId(self.next);
        self.next = self.next.saturating_add(1);
        id
    }

    pub fn column(&mut self, label: &str, data_type: DataType, nullable: bool) -> Column {
        Column {
            id: self.mint(),
            data_type,
            nullable,
            label: label.to_string(),
        }
    }
}

pub struct Column {
    pub id: ColumnId,
    pub data_type: DataType,
    pub nullable: bool,
    pub label: String,
}

repark_error::deep_leaf!(ColumnId);
repark_error::deep_struct!(Column {
    id,
    data_type,
    nullable,
    label
});
