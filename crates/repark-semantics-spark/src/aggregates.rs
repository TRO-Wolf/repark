use repark_analyzer::{
    AggregateRules, Canonical, Domain, GroupSource, HavingSource, Misplaced, Offending, Unsupported,
};
use repark_conf::{Flag, Snapshot};
use repark_error::Error;
use repark_function_api::{quoted_id, quoted_type};
use repark_types::{DataType, Scalar};

use crate::names::Cited;
use crate::relations::{not_yet, spark_error};
use crate::sorts::{Unsortable, holds};

pub const GROUP_BY_ORDINAL: Flag = Flag {
    key: "spark.sql.groupByOrdinal",
    default: true,
    difference: None,
};

pub const GROUP_BY_ALIASES: Flag = Flag {
    key: "spark.sql.groupByAliases",
    default: true,
    difference: None,
};

pub struct AggregateTable {
    pub sources: Cited<&'static [GroupSource]>,
    pub aliases: Cited<&'static str>,
    pub ordinal: Cited<(&'static str, &'static str)>,
    pub all: Cited<&'static str>,
    pub missing: Cited<(&'static str, &'static str)>,
    pub misplaced: Cited<&'static [(Misplaced, &'static str)]>,
    pub ungroupable: Cited<(&'static [Unsortable], &'static str)>,
    pub having: Cited<&'static [HavingSource]>,
    pub spelled: Cited<(&'static [&'static str], &'static [&'static str])>,
    pub canonical: Cited<&'static Canonical>,
}

pub static SPARK_CANONICAL: Canonical = Canonical {
    chained: &["+", "*", "&", "|", "^", "and", "or", "greatest", "least"],
    domains: &[
        ("+", Domain::Numeric),
        ("*", Domain::Numeric),
        ("&", Domain::Integral),
        ("|", Domain::Integral),
        ("^", Domain::Integral),
        ("and", Domain::Boolean),
        ("or", Domain::Boolean),
    ],
    unordered: &["=", "<=>"],
    mirrored: &[(">", "<"), (">=", "<=")],
    complements: &[("<", ">="), ("<=", ">"), (">", "<="), (">=", "<")],
    negation: "not",
    listed: "in",
    unsure: &["element_at", "get", "left"],
    unsure_prefixes: &["try_"],
    summed: "+",
};

pub static SPARK_AGGREGATES: AggregateTable = AggregateTable {
    sources: Cited {
        rule: &[GroupSource::Input, GroupSource::Alias],
        cells: &["a3c.s1.having601", "a3c.s1.keys680", "a3c.s1.keys602"],
    },
    aliases: Cited {
        rule: "spark.sql.groupByAliases",
        cells: &["a3c.s1.keys116", "a3c.s1.keys602"],
    },
    ordinal: Cited {
        rule: ("spark.sql.groupByOrdinal", "GROUP_BY_POS_OUT_OF_RANGE"),
        cells: &[
            "a3c.s1.ordinals135",
            "a3c.s1.ordinals114",
            "a3c.s1.ordinals96",
        ],
    },
    all: Cited {
        rule: "all",
        cells: &["a3c.s1.keys92", "a3c.s1.keys93"],
    },
    missing: Cited {
        rule: ("MISSING_AGGREGATION", "MISSING_GROUP_BY"),
        cells: &["a3c.s1.keys155", "a3c.s1.having86"],
    },
    misplaced: Cited {
        rule: &[
            (Misplaced::Where, "INVALID_WHERE_CONDITION"),
            (Misplaced::Grouping, "GROUP_BY_AGGREGATE"),
            (Misplaced::Nested, "NESTED_AGGREGATE_FUNCTION"),
            (Misplaced::Ordinal, "GROUP_BY_POS_AGGREGATE"),
            (Misplaced::StarOrdinal, "STAR_GROUP_BY_POS"),
            (Misplaced::SortOverHaving, "UNSUPPORTED_EXPR_FOR_OPERATOR"),
            (
                Misplaced::Nondeterministic,
                "AGGREGATE_FUNCTION_WITH_NONDETERMINISTIC_EXPRESSION",
            ),
        ],
        cells: &[
            "a3c.s1.checks581",
            "a3c.s1.checks314",
            "a3c.s1.checks239",
            "a3c.s1.ordinals88",
            "a3c.s1.ordinals245",
            "a3c.s1.ordered1105",
            "va3.d.danger222",
            "va3.d.danger230",
        ],
    },
    ungroupable: Cited {
        rule: (
            &[Unsortable::Variant],
            "GROUP_EXPRESSION_TYPE_IS_NOT_ORDERABLE",
        ),
        cells: &["a3c.s1.types183", "a3c.s1.types206"],
    },
    having: Cited {
        rule: &[
            HavingSource::Keys,
            HavingSource::Output,
            HavingSource::Input,
        ],
        cells: &["a3c.k284", "a3c.s1.having181", "a3c.s1.having1276"],
    },
    spelled: Cited {
        rule: (
            &["array_agg", "approx_top_k_combine"],
            &[
                "first",
                "first_value",
                "last",
                "last_value",
                "any_value",
                "approx_count_distinct",
            ],
        ),
        cells: &[
            "a3c.s1.each4",
            "a3c.s1.each14",
            "a3c.s1.calls81",
            "va3.e.each164",
        ],
    },
    canonical: Cited {
        rule: &SPARK_CANONICAL,
        cells: &[
            "cn.N001", "cn.N015", "cn.N022", "cn.N025", "cn.N031", "cn.N040", "cn.N044", "cn.N049",
            "cn.N051", "cn.N053", "cn.N057", "cn.N058", "cn.N070", "cn.N073", "cn.N094", "cn.N108",
            "cn.N126", "cn.N214", "cn.N216",
        ],
    },
};

fn quoted_if_needed(name: &str) -> String {
    let plain = name
        .chars()
        .next()
        .is_some_and(|first| !first.is_ascii_digit())
        && name
            .chars()
            .all(|letter| letter.is_ascii_alphanumeric() || letter == '_');
    if plain {
        name.to_string()
    } else {
        quoted_id(name)
    }
}

impl AggregateRules for AggregateTable {
    fn sources(&self) -> &[GroupSource] {
        self.sources.rule
    }

    fn aliases(&self, settings: &Snapshot) -> bool {
        settings.get(&GROUP_BY_ALIASES)
    }

    fn ordinal(&self, value: &Scalar, settings: &Snapshot) -> Option<i64> {
        if let Scalar::Integer(position) = value
            && settings.get(&GROUP_BY_ORDINAL)
        {
            return Some(i64::from(*position));
        }
        None
    }

    fn out_of_range(&self, ordinal: i64, count: usize) -> Error {
        spark_error(
            self.ordinal.rule.1,
            &[("index", ordinal.to_string()), ("size", count.to_string())],
        )
    }

    fn all(&self) -> Option<&'static str> {
        Some(self.all.rule)
    }

    fn missing(&self, sql: &str, grouped: bool) -> Error {
        let (with_keys, without) = self.missing.rule;
        if grouped {
            return spark_error(
                with_keys,
                &[
                    ("expression", format!("\"{sql}\"")),
                    ("expressionAnyValue", format!("\"any_value({sql})\"")),
                ],
            );
        }
        spark_error(without, &[])
    }

    fn misplaced(&self, place: Misplaced, offending: &Offending) -> Error {
        let name = self
            .misplaced
            .rule
            .iter()
            .find(|(found, _)| *found == place)
            .map_or("INTERNAL_ERROR", |(_, name)| *name);
        let quoted = |sql: &String| format!("\"{sql}\"");
        let parameters = match place {
            Misplaced::Nested | Misplaced::StarOrdinal => Some(Vec::new()),
            Misplaced::Grouping => offending
                .qualified
                .clone()
                .map(|sql| vec![("sqlExpr", sql)]),
            Misplaced::Ordinal => offending
                .position
                .as_ref()
                .zip(offending.qualified.as_ref())
                .map(|((index, alias), sql)| {
                    vec![
                        ("index", index.to_string()),
                        ("aggExpr", format!("{sql} AS {}", quoted_if_needed(alias))),
                    ]
                }),
            Misplaced::SortOverHaving => offending
                .sql
                .as_ref()
                .map(|sql| vec![("invalidExprSqls", quoted(sql))]),
            Misplaced::Nondeterministic => offending
                .sql
                .as_ref()
                .map(|sql| vec![("sqlExpr", quoted(sql))]),
            Misplaced::Where => None,
        };
        match parameters {
            Some(parameters) => spark_error(name, &parameters),
            None => not_yet(&Unsupported::OutputName("an expression in an error")),
        }
    }

    fn groupable(&self, data_type: &DataType, sql: &str) -> Result<(), Error> {
        let (kinds, condition) = self.ungroupable.rule;
        if kinds.iter().any(|kind| holds(data_type, *kind)) {
            return Err(spark_error(
                condition,
                &[
                    ("sqlExpr", format!("\"{sql}\"")),
                    ("dataType", quoted_type(&data_type.sql())),
                ],
            ));
        }
        Ok(())
    }

    fn having(&self) -> &[HavingSource] {
        self.having.rule
    }

    fn canonical(&self) -> &'static Canonical {
        self.canonical.rule
    }

    fn spelled(&self, written: &str, count: usize) -> Option<(String, usize)> {
        let name = written.to_ascii_lowercase();
        let (canonical, flagged) = self.spelled.rule;
        if canonical.contains(&name.as_str()) {
            return None;
        }
        let shown = if flagged.contains(&name.as_str()) {
            count.min(1)
        } else {
            count
        };
        Some((name, shown))
    }
}
