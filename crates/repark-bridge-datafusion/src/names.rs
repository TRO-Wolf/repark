use std::collections::HashMap;

use datafusion::common::{Column, TableReference};
use datafusion::logical_expr::Expr;
use repark_plan_logical::ColumnId;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Naming {
    Hash,
    Control,
    Dotted,
}

pub const NAMINGS: [Naming; 3] = [Naming::Hash, Naming::Control, Naming::Dotted];

impl Naming {
    fn column_prefix(self) -> &'static str {
        match self {
            Naming::Hash => "#",
            Naming::Control => "\u{0}c",
            Naming::Dotted => "c.",
        }
    }

    fn relation_prefix(self) -> &'static str {
        match self {
            Naming::Hash => "#r",
            Naming::Control => "\u{0}r",
            Naming::Dotted => "r.",
        }
    }

    #[must_use]
    pub fn id(self, id: ColumnId) -> String {
        format!("{}{}", self.column_prefix(), id.get())
    }

    #[must_use]
    pub fn relation(self, index: usize) -> TableReference {
        TableReference::bare(format!("{}{index}", self.relation_prefix()))
    }

    #[must_use]
    pub fn column(self, id: ColumnId) -> Expr {
        Expr::Column(Column::new_unqualified(self.id(id)))
    }

    #[must_use]
    pub fn parse(self, name: &str) -> Option<u64> {
        digits(name.strip_prefix(self.column_prefix())?)
    }

    #[must_use]
    pub fn parse_relation(self, name: &str) -> Option<usize> {
        let found = digits(name.strip_prefix(self.relation_prefix())?)?;
        usize::try_from(found).ok()
    }

    pub(crate) fn back(
        self,
        text: &str,
        labels: &HashMap<u64, String>,
        tables: &[String],
    ) -> String {
        let mut out = String::with_capacity(text.len());
        let mut rest = text;
        while !rest.is_empty() {
            let column = self.replace(rest, self.column_prefix(), |found| {
                labels.get(&found).cloned()
            });
            let relation = self.replace(rest, self.relation_prefix(), |found| {
                usize::try_from(found)
                    .ok()
                    .and_then(|index| tables.get(index).cloned())
            });
            if let Some((name, used)) = relation.or(column) {
                out.push_str(&name);
                rest = rest.get(used..).unwrap_or_default();
                continue;
            }
            let mut characters = rest.chars();
            if let Some(character) = characters.next() {
                out.push(character);
            }
            rest = characters.as_str();
        }
        out
    }

    fn replace(
        self,
        text: &str,
        prefix: &str,
        name_of: impl Fn(u64) -> Option<String>,
    ) -> Option<(String, usize)> {
        let after = text.strip_prefix(prefix)?;
        let length = after.bytes().take_while(u8::is_ascii_digit).count();
        let found = digits(after.get(..length)?)?;
        Some((name_of(found)?, prefix.len() + length))
    }
}

fn digits(text: &str) -> Option<u64> {
    if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}
