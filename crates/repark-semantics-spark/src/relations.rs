use repark_analyzer::{
    LimitClause, LimitValue, RelationKind, RelationRules, RelationSource, SetOperation,
    SetOperator, Unsupported,
};
use repark_error::stack::{Depth, descend};
use repark_error::{Condition, Error};
use repark_function_api::quoted_type;
use repark_plan_spec::{Expr, ExprKind};
use repark_types::{DataType, DecimalValue, Field, Scalar, ZoneName};

use crate::common::Width;
use crate::names::Cited;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LimitCheck {
    Unfoldable,
    NotInteger,
    Null,
    Negative,
}

pub struct RelationTable {
    pub order: Cited<&'static [RelationSource]>,
    pub renamed: Cited<&'static str>,
    pub inline_name: Cited<&'static str>,
    pub inline_arity: Cited<&'static str>,
    pub inline_value: Cited<&'static str>,
    pub inline_late: Cited<&'static [&'static str]>,
    pub inline_common: Cited<(Width, &'static str)>,
    pub limit: Cited<&'static [(LimitCheck, &'static str)]>,
    pub limit_and_offset: Cited<(u64, &'static str)>,
    pub set_arity: Cited<&'static str>,
    pub set_common: Cited<(Width, &'static str)>,
    pub set_distinct: Cited<&'static [(SetBan, &'static str)]>,
    pub set_merge: Cited<&'static [(SetOperator, SetMerge)]>,
    pub set_match: Cited<&'static [(SetOperator, SetMatch)]>,
    pub travel: Cited<&'static str>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SetMatch {
    Names,
    Position,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SetMerge {
    Left,
    UnionLike,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SetBan {
    Map,
    Variant,
}

pub static SPARK_RELATIONS: RelationTable = RelationTable {
    order: Cited {
        rule: &[RelationSource::CommonTable, RelationSource::Catalog],
        cells: &[
            "a3.s1.cte198",
            "a3.s1.cte23",
            "a3.s1.cte101",
            "a3.s1.cte760",
        ],
    },
    renamed: Cited {
        rule: "ASSIGNMENT_ARITY_MISMATCH",
        cells: &["a3.s1.derived170", "a3.s1.cte256"],
    },
    inline_name: Cited {
        rule: "col",
        cells: &["a3.s1.inline856"],
    },
    inline_arity: Cited {
        rule: "INVALID_INLINE_TABLE.NUM_COLUMNS_MISMATCH",
        cells: &["a3.s1.inline18", "a3.s1.inline106"],
    },
    inline_value: Cited {
        rule: "INVALID_INLINE_TABLE.CANNOT_EVALUATE_EXPRESSION_IN_INLINE_TABLE",
        cells: &["a3.s1.inline647"],
    },
    inline_late: Cited {
        rule: &[
            "current_catalog",
            "current_database",
            "current_schema",
            "current_user",
            "user",
            "session_user",
            "current_time",
            "current_timezone",
            "current_date",
            "curdate",
            "current_timestamp",
            "now",
            "localtimestamp",
        ],
        cells: &["a3.s1.inline649", "a3.k494"],
    },
    inline_common: Cited {
        rule: (
            Width::WiderWithoutStrings,
            "INVALID_INLINE_TABLE.INCOMPATIBLE_TYPES_IN_INLINE_TABLE",
        ),
        cells: &["a3.s1.inline110", "a3.s1.inline12"],
    },
    limit: Cited {
        rule: &[
            (
                LimitCheck::Unfoldable,
                "INVALID_LIMIT_LIKE_EXPRESSION.IS_UNFOLDABLE",
            ),
            (
                LimitCheck::NotInteger,
                "INVALID_LIMIT_LIKE_EXPRESSION.DATA_TYPE",
            ),
            (LimitCheck::Null, "INVALID_LIMIT_LIKE_EXPRESSION.IS_NULL"),
            (
                LimitCheck::Negative,
                "INVALID_LIMIT_LIKE_EXPRESSION.IS_NEGATIVE",
            ),
        ],
        cells: &[
            "a3.s1.limit38",
            "a3.s1.limit0",
            "a3.s1.limit15",
            "a3.s1.limit60",
            "a3.s1.limit367",
        ],
    },
    limit_and_offset: Cited {
        rule: (2_147_483_647, "SUM_OF_LIMIT_AND_OFFSET_EXCEEDS_MAX_INT"),
        cells: &[
            "a3.s1.limit254",
            "a3.s1.limit817",
            "a3.s1.limit367",
            "x4.s9.limitai68",
            "x4.s9.limitai69",
            "x4.s9.limitni69",
        ],
    },
    travel: Cited {
        rule: "INVALID_TIME_TRAVEL_TIMESTAMP_EXPR.INPUT",
        cells: &["tt1.T10", "tt1.T24", "tt1.R08", "tt1.R09"],
    },
    set_arity: Cited {
        rule: "NUM_COLUMNS_MISMATCH",
        cells: &["a3.s1.set84", "a3.s1.set82"],
    },
    set_common: Cited {
        rule: (Width::Wider, "INCOMPATIBLE_COLUMN_TYPE"),
        cells: &["a3.s1.set2", "a3.s1.set30"],
    },
    set_distinct: Cited {
        rule: &[
            (SetBan::Map, "UNSUPPORTED_FEATURE.SET_OPERATION_ON_MAP_TYPE"),
            (
                SetBan::Variant,
                "UNSUPPORTED_FEATURE.SET_OPERATION_ON_VARIANT_TYPE",
            ),
        ],
        cells: &["f2.s2.set226", "f3.s3.set906"],
    },
    set_merge: Cited {
        rule: &[
            (SetOperator::Union, SetMerge::UnionLike),
            (SetOperator::Intersect, SetMerge::Left),
            (SetOperator::Except, SetMerge::Left),
        ],
        cells: &[
            "f11.s11.set347",
            "f11.s11.set713",
            "f12.s12.set533",
            "a3.h1.set1",
            "a3.h1.set3",
            "a3.h1.set5",
            "a3.h1.set7",
            "a3.h1.set9",
        ],
    },
    set_match: Cited {
        rule: &[
            (SetOperator::Union, SetMatch::Position),
            (SetOperator::Intersect, SetMatch::Names),
            (SetOperator::Except, SetMatch::Names),
        ],
        cells: &[
            "set2.s1.structs4",
            "set2.s1.structs10",
            "set2.s1.structs86",
            "set2.s1.structs120",
            "set2.s1.structs124",
            "set2.s1.structs126",
            "set2.s1.structs128",
            "set2.s1.structs132",
            "set2.s1.structs140",
        ],
    },
};

#[must_use]
pub fn operator_name(operation: SetOperation) -> &'static str {
    match (operation.operator, operation.distinct) {
        (SetOperator::Union, _) => "UNION",
        (SetOperator::Intersect, true) => "INTERSECT",
        (SetOperator::Intersect, false) => "INTERSECT ALL",
        (SetOperator::Except, true) => "EXCEPT",
        (SetOperator::Except, false) => "EXCEPT ALL",
    }
}

pub const ANSI_OFF_HINT: &str = "\nTo fix the error, you might need to add explicit type casts. If necessary set spark.sql.ansi.enabled to false to bypass this error.";

#[must_use]
pub fn holds(data_type: &DataType, ban: SetBan) -> bool {
    let mut pending = vec![data_type];
    while let Some(current) = pending.pop() {
        let found = match ban {
            SetBan::Map => matches!(current, DataType::Map { .. }),
            SetBan::Variant => matches!(current, DataType::Variant),
        };
        if found {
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

fn union_like(left: &DataType, right: &DataType, depth: Depth) -> DataType {
    let inner = |one: &DataType, two: &DataType| descend(depth, |next| union_like(one, two, next));
    match (left, right) {
        (
            DataType::Array {
                element,
                contains_null,
            },
            DataType::Array {
                element: other,
                contains_null: other_null,
            },
        ) => DataType::array(inner(element, other), *contains_null || *other_null),
        (
            DataType::Map {
                key,
                value,
                value_contains_null,
            },
            DataType::Map {
                key: other_key,
                value: other_value,
                value_contains_null: other_null,
            },
        ) => DataType::map(
            inner(key, other_key),
            inner(value, other_value),
            *value_contains_null || *other_null,
        ),
        (DataType::Struct(fields), DataType::Struct(others)) => DataType::Struct(
            fields
                .iter()
                .zip(others.iter())
                .map(|(field, other)| {
                    Field::new(
                        field.name(),
                        inner(field.data_type(), other.data_type()),
                        field.nullable() || other.nullable(),
                    )
                    .with_metadata_of(field)
                })
                .collect(),
        ),
        (kept, _) => kept.clone(),
    }
}

#[must_use]
pub fn matched(operation: SetOperation) -> SetMatch {
    SPARK_RELATIONS
        .set_match
        .rule
        .iter()
        .find(|(operator, _)| *operator == operation.operator)
        .map_or(SetMatch::Names, |(_, found)| *found)
}

#[must_use]
pub fn merged(operation: SetOperation, left: &DataType, right: &DataType) -> DataType {
    let merge = SPARK_RELATIONS
        .set_merge
        .rule
        .iter()
        .find(|(operator, _)| *operator == operation.operator)
        .map_or(SetMerge::Left, |(_, merge)| *merge);
    match merge {
        SetMerge::Left => left.clone(),
        SetMerge::UnionLike => union_like(left, right, Depth::START),
    }
}

const MICROS_PER_SECOND: i64 = 1_000_000;
const SECONDS_PER_DAY: i64 = 86_400;

fn out_of_range() -> Error {
    not_yet(&Unsupported::TimeTravel("to a timestamp out of range"))
}

fn decimal_micros(value: DecimalValue) -> Option<i64> {
    let scale = u32::from(value.data_type().scale());
    let micros = if scale <= 6 {
        value
            .unscaled()
            .checked_mul(10_i128.checked_pow(6 - scale)?)?
    } else {
        value.unscaled() / 10_i128.checked_pow(scale - 6)?
    };
    i64::try_from(micros).ok()
}

fn local_instant(zone: &str, local: i64) -> Result<i64, Error> {
    let fixed = ZoneName::read(zone)
        .and_then(|name| name.fixed())
        .ok_or_else(|| {
            not_yet(&Unsupported::TimeTravel(
                "to a date or a local timestamp in a session time zone that is not a fixed offset",
            ))
        })?;
    let second = local.div_euclid(MICROS_PER_SECOND);
    let micro = u32::try_from(local.rem_euclid(MICROS_PER_SECOND)).ok();
    micro
        .and_then(|micro| fixed.instant(second, micro, None))
        .ok_or_else(out_of_range)
}

pub(crate) fn not_yet(what: &Unsupported) -> Error {
    Error::new(
        Condition::ReparkNotSupportedYet,
        [
            ("construct", what.construct()),
            ("unit", what.unit().to_string()),
        ],
    )
    .unwrap_or_else(Error::from)
}

#[must_use]
pub fn spark_error(name: &'static str, parameters: &[(&str, String)]) -> Error {
    let not_held = || not_yet(&Unsupported::Condition(name));
    match Condition::from_name(name) {
        Some(condition) => Error::new(
            condition,
            parameters.iter().map(|(key, value)| (*key, value.clone())),
        )
        .unwrap_or_else(|_| not_held()),
        None => not_held(),
    }
}

impl RelationRules for RelationTable {
    fn order(&self) -> &[RelationSource] {
        self.order.rule
    }

    fn renamed(&self, _kind: RelationKind, _alias: &str, columns: usize, names: usize) -> Error {
        spark_error(
            self.renamed.rule,
            &[
                ("numExpr", names.to_string()),
                ("numTarget", columns.to_string()),
            ],
        )
    }

    fn inline_name(&self, position: usize) -> String {
        format!("{}{}", self.inline_name.rule, position.saturating_add(1))
    }

    fn inline_arity(&self, expected: usize, found: usize, row: usize) -> Error {
        spark_error(
            self.inline_arity.rule,
            &[
                ("expectedNumCols", expected.to_string()),
                ("actualNumCols", found.to_string()),
                ("rowIndex", row.to_string()),
            ],
        )
    }

    fn inline_value(&self, sql: &str) -> Error {
        spark_error(self.inline_value.rule, &[("expr", format!("\"{sql}\""))])
    }

    fn evaluated_late(&self, function: &str) -> bool {
        self.inline_late.rule.contains(&function)
    }

    fn limit(&self, value: &LimitValue<'_>) -> Result<Option<u64>, Error> {
        let name = match value.clause {
            LimitClause::Limit => "limit",
            LimitClause::Offset => "offset",
        };
        for (check, condition) in self.limit.rule {
            let failed = match check {
                LimitCheck::Unfoldable => !value.foldable,
                LimitCheck::NotInteger => !matches!(value.data_type, DataType::Integer),
                LimitCheck::Null => matches!(value.value, Some(Scalar::Null(_))),
                LimitCheck::Negative => {
                    matches!(value.value, Some(Scalar::Integer(found)) if *found < 0)
                }
            };
            if failed {
                let Some(sql) = value.sql else {
                    return Err(not_yet(&Unsupported::OutputName(
                        "an expression in an error",
                    )));
                };
                let mut parameters =
                    vec![("name", name.to_string()), ("expr", format!("\"{sql}\""))];
                match (check, value.value) {
                    (LimitCheck::NotInteger, _) => {
                        parameters.push(("dataType", quoted_type(&value.data_type.sql())));
                    }
                    (LimitCheck::Negative, Some(Scalar::Integer(found))) => {
                        parameters.push(("v", found.to_string()));
                    }
                    _ => {}
                }
                return Err(spark_error(condition, &parameters));
            }
        }
        Ok(match value.value {
            Some(Scalar::Integer(found)) => u64::try_from(*found).ok(),
            Some(_) | None => None,
        })
    }

    fn travel_time(&self, at: &Expr, zone: &str) -> Result<i64, Error> {
        let ExprKind::Literal { value } = &at.kind else {
            return Err(not_yet(&Unsupported::TimeTravel(
                "to a timestamp expression that is not a literal",
            )));
        };
        let refused = |sql: &str| spark_error(self.travel.rule, &[("expr", format!("\"{sql}\""))]);
        let seconds = |seconds: i64| Ok(seconds.saturating_mul(MICROS_PER_SECOND));
        match value {
            Scalar::Null(DataType::Null) => Err(refused("NULL")),
            Scalar::Boolean(true) => Err(refused("true")),
            Scalar::Boolean(false) => Err(refused("false")),
            Scalar::Timestamp(micros) => Ok(*micros),
            Scalar::Byte(found) => seconds(i64::from(*found)),
            Scalar::Short(found) => seconds(i64::from(*found)),
            Scalar::Integer(found) => seconds(i64::from(*found)),
            Scalar::Long(found) => seconds(*found),
            Scalar::Decimal(found) => decimal_micros(*found).ok_or_else(out_of_range),
            Scalar::Date(days) => i64::from(*days)
                .checked_mul(SECONDS_PER_DAY * MICROS_PER_SECOND)
                .ok_or_else(out_of_range)
                .and_then(|local| local_instant(zone, local)),
            Scalar::TimestampNtz(local) => local_instant(zone, *local),
            Scalar::String(..) => Err(not_yet(&Unsupported::TimeTravel(
                "to a timestamp written as a string",
            ))),
            Scalar::Null(_)
            | Scalar::Float(_)
            | Scalar::Double(_)
            | Scalar::Char(_)
            | Scalar::Binary(_)
            | Scalar::Time(_)
            | Scalar::CalendarInterval(_)
            | Scalar::YearMonthInterval(_)
            | Scalar::DayTimeInterval(_)
            | Scalar::Array(_)
            | Scalar::Map(_)
            | Scalar::Struct(_) => Err(not_yet(&Unsupported::TimeTravel(
                "to a timestamp literal of another type",
            ))),
        }
    }

    fn limit_and_offset(&self, limit: u64, offset: u64) -> Result<(), Error> {
        let (most, condition) = self.limit_and_offset.rule;
        if limit.saturating_add(offset) <= most {
            return Ok(());
        }
        Err(spark_error(
            condition,
            &[("limit", limit.to_string()), ("offset", offset.to_string())],
        ))
    }

    fn set_arity(&self, operation: SetOperation, first: usize, found: usize) -> Error {
        spark_error(
            self.set_arity.rule,
            &[
                ("operator", operator_name(operation).to_string()),
                ("firstNumColumns", first.to_string()),
                ("invalidOrdinalNum", "second".to_string()),
                ("invalidNumColumns", found.to_string()),
            ],
        )
    }
}
