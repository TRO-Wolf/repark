use repark_analyzer::{OnFailure, SortRules, SortSource};
use repark_conf::{Flag, Snapshot};
use repark_error::Error;
use repark_function_api::quoted_type;
use repark_types::{DataType, Scalar};

use crate::names::Cited;
use crate::relations::spark_error;

pub const ORDER_BY_ORDINAL: Flag = Flag {
    key: "spark.sql.orderByOrdinal",
    default: true,
    difference: None,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unsortable {
    Map,
    Variant,
    Interval,
}

pub struct SortTable {
    pub sources: Cited<&'static [SortSource]>,
    pub on_failure: Cited<OnFailure>,
    pub ascending: Cited<bool>,
    pub nulls_first: Cited<(bool, bool)>,
    pub ordinal: Cited<&'static str>,
    pub all: Cited<&'static str>,
    pub unsortable: Cited<(&'static [Unsortable], &'static str)>,
    pub distinct: Cited<&'static [(Unsortable, &'static str)]>,
}

pub static SPARK_SORTS: SortTable = SortTable {
    sources: Cited {
        rule: &[SortSource::Output, SortSource::Input],
        cells: &[
            "a3b.s1.names248",
            "a3b.s1.names335",
            "a3b.s1.names129",
            "a3b.s1.above14",
        ],
    },
    on_failure: Cited {
        rule: OnFailure::FallThrough,
        cells: &["a3b.s1.names416", "a3b.s1.paths542", "a3b.k195"],
    },
    ascending: Cited {
        rule: true,
        cells: &["a3b.s1.names129"],
    },
    nulls_first: Cited {
        rule: (true, false),
        cells: &["a3b.s1.names129", "a3b.s1.names196", "a3b.s1.types26"],
    },
    ordinal: Cited {
        rule: "ORDER_BY_POS_OUT_OF_RANGE",
        cells: &[
            "a3b.s1.ordinals472",
            "a3b.s1.ordinals241",
            "a3b.s1.above1278",
        ],
    },
    all: Cited {
        rule: "all",
        cells: &["a3b.s1.all74", "a3b.s1.all806"],
    },
    unsortable: Cited {
        rule: (
            &[Unsortable::Map, Unsortable::Variant, Unsortable::Interval],
            "DATATYPE_MISMATCH.INVALID_ORDERING_TYPE",
        ),
        cells: &[
            "a3b.s1.paths0",
            "a3b.s1.types1448",
            "a3b.s1.names149",
            "a3b.s1.types237",
            "a3b.s1.types212",
        ],
    },
    distinct: Cited {
        rule: &[
            (
                Unsortable::Map,
                "UNSUPPORTED_FEATURE.SET_OPERATION_ON_MAP_TYPE",
            ),
            (
                Unsortable::Variant,
                "UNSUPPORTED_FEATURE.SET_OPERATION_ON_VARIANT_TYPE",
            ),
        ],
        cells: &[
            "a3b.s1.distinct89",
            "a3b.s1.types11",
            "a3b.s1.types211",
            "a3b2.s2.types323",
        ],
    },
};

fn is(data_type: &DataType, kind: Unsortable) -> bool {
    match kind {
        Unsortable::Map => matches!(data_type, DataType::Map { .. }),
        Unsortable::Variant => matches!(data_type, DataType::Variant),
        Unsortable::Interval => matches!(data_type, DataType::CalendarInterval),
    }
}

#[must_use]
pub fn holds(data_type: &DataType, kind: Unsortable) -> bool {
    let mut pending = vec![data_type];
    while let Some(current) = pending.pop() {
        if is(current, kind) {
            return true;
        }
        if let DataType::Array { element, .. } = current {
            pending.push(element);
        }
        if let DataType::Map { key, value, .. } = current {
            pending.push(key);
            pending.push(value);
        }
        if let DataType::Struct(fields) = current {
            pending.extend(fields.iter().map(repark_types::Field::data_type));
        }
    }
    false
}

impl SortRules for SortTable {
    fn sources(&self) -> &[SortSource] {
        self.sources.rule
    }

    fn on_failure(&self) -> OnFailure {
        self.on_failure.rule
    }

    fn ascending(&self) -> bool {
        self.ascending.rule
    }

    fn nulls_first(&self, ascending: bool) -> bool {
        let (when_ascending, when_descending) = self.nulls_first.rule;
        if ascending {
            when_ascending
        } else {
            when_descending
        }
    }

    fn ordinal(&self, value: &Scalar, settings: &Snapshot) -> Option<i64> {
        if let Scalar::Integer(position) = value
            && settings.get(&ORDER_BY_ORDINAL)
        {
            return Some(i64::from(*position));
        }
        None
    }

    fn out_of_range(&self, ordinal: i64, count: usize) -> Error {
        spark_error(
            self.ordinal.rule,
            &[("index", ordinal.to_string()), ("size", count.to_string())],
        )
    }

    fn all(&self) -> Option<&'static str> {
        Some(self.all.rule)
    }

    fn orderable(
        &self,
        data_type: &DataType,
        sql: &str,
        ascending: bool,
        nulls_first: bool,
    ) -> Result<(), Error> {
        let (kinds, condition) = self.unsortable.rule;
        if kinds.iter().any(|kind| holds(data_type, *kind)) {
            let direction = if ascending { "ASC" } else { "DESC" };
            let nulls = if nulls_first { "FIRST" } else { "LAST" };
            return Err(spark_error(
                condition,
                &[
                    ("functionName", "`sortorder`".to_string()),
                    ("dataType", quoted_type(&data_type.sql())),
                    ("sqlExpr", format!("\"{sql} {direction} NULLS {nulls}\"")),
                ],
            ));
        }
        Ok(())
    }

    fn distinct(&self, names: &[String], types: &[DataType]) -> Result<(), Error> {
        for (kind, condition) in self.distinct.rule {
            for (name, data_type) in names.iter().zip(types) {
                if !holds(data_type, *kind) {
                    continue;
                }
                return Err(spark_error(
                    condition,
                    &[
                        ("colName", format!("`{name}`")),
                        ("dataType", quoted_type(&data_type.sql())),
                    ],
                ));
            }
        }
        Ok(())
    }
}
