use repark_analyzer::{CommonNames, JoinKind, JoinRules, JoinSide, UsingKey};
use repark_error::Error;
use repark_types::DataType;

use crate::names::Cited;
use crate::relations::spark_error;

pub struct JoinTable {
    pub not_boolean: Cited<&'static str>,
    pub not_deterministic: Cited<&'static str>,
    pub using_missing: Cited<&'static str>,
    pub using_key: Cited<&'static [(JoinKind, UsingKey)]>,
    pub merge: Cited<&'static str>,
    pub natural: Cited<CommonNames>,
    pub natural_kinds: Cited<&'static [JoinKind]>,
    pub qualified_star_hidden: Cited<bool>,
}

pub static SPARK_JOINS: JoinTable = JoinTable {
    not_boolean: Cited {
        rule: "JOIN_CONDITION_IS_NOT_BOOLEAN_TYPE",
        cells: &["a3d.s1.kinds146", "a3d.s1.kinds168"],
    },
    not_deterministic: Cited {
        rule: "INVALID_NON_DETERMINISTIC_EXPRESSIONS",
        cells: &["c.s9.more2", "c.s9.more3", "c.s9.more4", "c.s9.more5"],
    },
    using_missing: Cited {
        rule: "UNRESOLVED_USING_COLUMN_FOR_JOIN",
        cells: &["a3d.s1.using162", "a3d.s1.using191"],
    },
    using_key: Cited {
        rule: &[
            (JoinKind::Inner, UsingKey::Left),
            (JoinKind::Left, UsingKey::Left),
            (JoinKind::Semi, UsingKey::Left),
            (JoinKind::Anti, UsingKey::Left),
            (JoinKind::Right, UsingKey::Right),
            (JoinKind::Full, UsingKey::Merged),
        ],
        cells: &[
            "a3d.s1.using1000",
            "a3d.s1.using1294",
            "a3d.s1.using270",
            "a3d.s1.using1214",
            "a3d.s1.using523",
            "a3d.s1.using163",
        ],
    },
    merge: Cited {
        rule: "coalesce",
        cells: &["a3d.s1.using163", "a3d.s1.using192", "a3d.s1.types405"],
    },
    natural: Cited {
        rule: CommonNames::Exact,
        cells: &["a3d.s1.using316", "a3d.s1.using667"],
    },
    natural_kinds: Cited {
        rule: &[
            JoinKind::Inner,
            JoinKind::Left,
            JoinKind::Right,
            JoinKind::Full,
        ],
        cells: &["a3d.s1.using479", "a3d.s1.using455"],
    },
    qualified_star_hidden: Cited {
        rule: true,
        cells: &["a3d.s1.using218", "a3d.s1.using192", "a3d.s1.using396"],
    },
};

fn quoted(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

impl JoinRules for JoinTable {
    fn not_boolean(&self, sql: &str, data_type: &DataType) -> Error {
        spark_error(
            self.not_boolean.rule,
            &[
                ("joinCondition", format!("\"{sql}\"")),
                ("conditionType", format!("\"{}\"", data_type.sql())),
            ],
        )
    }

    fn not_deterministic(&self, sql: &str) -> Error {
        spark_error(
            self.not_deterministic.rule,
            &[("sqlExprs", format!("\"{sql}\""))],
        )
    }

    fn using_missing(&self, name: &str, side: JoinSide, columns: &[String]) -> Error {
        let mut sorted: Vec<&String> = columns.iter().collect();
        sorted.sort();
        let suggestion: Vec<String> = sorted.into_iter().map(|column| quoted(column)).collect();
        let side = match side {
            JoinSide::Left => "left",
            JoinSide::Right => "right",
        };
        spark_error(
            self.using_missing.rule,
            &[
                ("colName", quoted(name)),
                ("side", side.to_string()),
                ("suggestion", suggestion.join(", ")),
            ],
        )
    }

    fn using_key(&self, kind: JoinKind) -> UsingKey {
        self.using_key
            .rule
            .iter()
            .find(|(written, _)| *written == kind)
            .map_or(UsingKey::Left, |(_, key)| *key)
    }

    fn merge(&self) -> &'static str {
        self.merge.rule
    }

    fn natural(&self) -> CommonNames {
        self.natural.rule
    }

    fn natural_kinds(&self) -> &[JoinKind] {
        self.natural_kinds.rule
    }

    fn qualified_star_hidden(&self) -> bool {
        self.qualified_star_hidden.rule
    }
}
