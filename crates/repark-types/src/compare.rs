use std::sync::Arc;

use crate::columns::{Field, Metadata, Schema};
use crate::logical::DataType;

mod metadata;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Names {
    Exact,
    IgnoreCase,
    Ignore,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Nulls {
    Exact,
    Ignore,
    Widening,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Meta {
    Ignore,
    Bits,
    Spark,
}

#[derive(Debug, Clone, Copy)]
struct Rules {
    names: Names,
    nulls: Nulls,
    metadata: Meta,
    ids: bool,
}

const EXACT: Rules = Rules {
    names: Names::Exact,
    nulls: Nulls::Exact,
    metadata: Meta::Bits,
    ids: true,
};

const SPARK_EQUALS: Rules = Rules {
    metadata: Meta::Spark,
    ids: false,
    ..EXACT
};

const IGNORE_NULLABILITY: Rules = Rules {
    names: Names::Exact,
    nulls: Nulls::Ignore,
    metadata: Meta::Ignore,
    ids: false,
};

const IGNORE_CASE_AND_NULLABILITY: Rules = Rules {
    names: Names::IgnoreCase,
    ..IGNORE_NULLABILITY
};

const STRUCTURAL: Rules = Rules {
    names: Names::Ignore,
    nulls: Nulls::Exact,
    metadata: Meta::Ignore,
    ids: false,
};

const STRUCTURAL_IGNORE_NULLABILITY: Rules = Rules {
    nulls: Nulls::Ignore,
    ..STRUCTURAL
};

const COMPATIBLE_NULLABILITY: Rules = Rules {
    names: Names::Exact,
    nulls: Nulls::Widening,
    metadata: Meta::Ignore,
    ids: false,
};

fn nulls_match(rules: Rules, from: bool, to: bool) -> bool {
    match rules.nulls {
        Nulls::Exact => from == to,
        Nulls::Ignore => true,
        Nulls::Widening => to || !from,
    }
}

fn names_match(rules: Rules, a: &str, b: &str) -> bool {
    match rules.names {
        Names::Exact => a == b,
        Names::IgnoreCase => crate::fold::equals_ignore_case(a, b),
        Names::Ignore => true,
    }
}

fn metadata_match(rules: Rules, a: &Metadata, b: &Metadata) -> bool {
    match rules.metadata {
        Meta::Ignore => true,
        Meta::Bits => a == b,
        Meta::Spark => metadata::spark_equals(a, b),
    }
}

fn field_facts_match(rules: Rules, a: &Field, b: &Field) -> bool {
    std::ptr::eq(a, b)
        || (names_match(rules, a.name(), b.name())
            && nulls_match(rules, a.nullable(), b.nullable())
            && metadata_match(rules, a.metadata(), b.metadata())
            && (!rules.ids || a.id() == b.id()))
}

fn fields_match(rules: Rules, a: &Field, b: &Field) -> bool {
    field_facts_match(rules, a, b) && types_match(rules, a.data_type(), b.data_type())
}

fn push_shared<'a>(
    pending: &mut Vec<(&'a DataType, &'a DataType)>,
    a: &'a Arc<DataType>,
    b: &'a Arc<DataType>,
) {
    if !Arc::ptr_eq(a, b) {
        pending.push((a, b));
    }
}

fn types_match(rules: Rules, a: &DataType, b: &DataType) -> bool {
    let mut pending = vec![(a, b)];
    while let Some(pair) = pending.pop() {
        if std::ptr::eq(pair.0, pair.1) {
            continue;
        }
        let equal = match pair {
            (
                DataType::Array {
                    element: ea,
                    contains_null: na,
                },
                DataType::Array {
                    element: eb,
                    contains_null: nb,
                },
            ) => {
                push_shared(&mut pending, ea, eb);
                nulls_match(rules, *na, *nb)
            }
            (
                DataType::Map {
                    key: ka,
                    value: va,
                    value_contains_null: na,
                },
                DataType::Map {
                    key: kb,
                    value: vb,
                    value_contains_null: nb,
                },
            ) => {
                push_shared(&mut pending, ka, kb);
                push_shared(&mut pending, va, vb);
                nulls_match(rules, *na, *nb)
            }
            (DataType::Struct(fa), DataType::Struct(fb)) => {
                for (x, y) in fa.iter().zip(fb) {
                    push_shared(&mut pending, x.shared_type(), y.shared_type());
                }
                fa.len() == fb.len()
                    && fa
                        .iter()
                        .zip(fb)
                        .all(|(x, y)| field_facts_match(rules, x, y))
            }
            (left, right) => leaf_equal(left, right),
        };
        if !equal {
            return false;
        }
    }
    true
}

fn leaf_equal(a: &DataType, b: &DataType) -> bool {
    match (a, b) {
        (DataType::Decimal(x), DataType::Decimal(y)) => x == y,
        (DataType::String(x), DataType::String(y)) => x == y,
        (DataType::Char(x), DataType::Char(y)) | (DataType::Varchar(x), DataType::Varchar(y)) => {
            x == y
        }
        (DataType::Time(x), DataType::Time(y)) => x == y,
        (DataType::YearMonthInterval(x), DataType::YearMonthInterval(y)) => x == y,
        (DataType::DayTimeInterval(x), DataType::DayTimeInterval(y)) => x == y,
        (DataType::Geometry(x), DataType::Geometry(y)) => x == y,
        (DataType::Geography(x), DataType::Geography(y)) => x == y,
        (DataType::Null, DataType::Null)
        | (DataType::Boolean, DataType::Boolean)
        | (DataType::Byte, DataType::Byte)
        | (DataType::Short, DataType::Short)
        | (DataType::Integer, DataType::Integer)
        | (DataType::Long, DataType::Long)
        | (DataType::Float, DataType::Float)
        | (DataType::Double, DataType::Double)
        | (DataType::Binary, DataType::Binary)
        | (DataType::Date, DataType::Date)
        | (DataType::Timestamp, DataType::Timestamp)
        | (DataType::TimestampNtz, DataType::TimestampNtz)
        | (DataType::TimestampNs, DataType::TimestampNs)
        | (DataType::TimestampTzNs, DataType::TimestampTzNs)
        | (DataType::CalendarInterval, DataType::CalendarInterval)
        | (DataType::Variant, DataType::Variant) => true,
        (
            DataType::Null
            | DataType::Boolean
            | DataType::Byte
            | DataType::Short
            | DataType::Integer
            | DataType::Long
            | DataType::Float
            | DataType::Double
            | DataType::Decimal(_)
            | DataType::String(_)
            | DataType::Char(_)
            | DataType::Varchar(_)
            | DataType::Binary
            | DataType::Date
            | DataType::Timestamp
            | DataType::TimestampNtz
            | DataType::TimestampNs
            | DataType::TimestampTzNs
            | DataType::Time(_)
            | DataType::CalendarInterval
            | DataType::YearMonthInterval(_)
            | DataType::DayTimeInterval(_)
            | DataType::Array { .. }
            | DataType::Map { .. }
            | DataType::Struct(_)
            | DataType::Variant
            | DataType::Geometry(_)
            | DataType::Geography(_),
            _,
        ) => false,
    }
}

impl DataType {
    #[must_use]
    pub fn equals_exact(&self, other: &DataType) -> bool {
        types_match(EXACT, self, other)
    }

    #[must_use]
    pub fn equals_ignore_field_ids(&self, other: &DataType) -> bool {
        types_match(SPARK_EQUALS, self, other)
    }

    #[must_use]
    pub fn equals_ignore_nullability(&self, other: &DataType) -> bool {
        types_match(IGNORE_NULLABILITY, self, other)
    }

    #[must_use]
    pub fn equals_ignore_case_and_nullability(&self, other: &DataType) -> bool {
        types_match(IGNORE_CASE_AND_NULLABILITY, self, other)
    }

    #[must_use]
    pub fn same_type(&self, other: &DataType, case_sensitive: bool) -> bool {
        if case_sensitive {
            self.equals_ignore_nullability(other)
        } else {
            self.equals_ignore_case_and_nullability(other)
        }
    }

    #[must_use]
    pub fn equals_structurally(&self, other: &DataType, ignore_nullability: bool) -> bool {
        let rules = if ignore_nullability {
            STRUCTURAL_IGNORE_NULLABILITY
        } else {
            STRUCTURAL
        };
        types_match(rules, self, other)
    }

    #[must_use]
    pub fn equals_ignore_compatible_nullability(&self, to: &DataType) -> bool {
        types_match(COMPATIBLE_NULLABILITY, self, to)
    }
}

impl PartialEq for DataType {
    fn eq(&self, other: &Self) -> bool {
        self.equals_exact(other)
    }
}

impl Eq for DataType {}

impl Field {
    #[must_use]
    pub fn equals_exact(&self, other: &Field) -> bool {
        fields_match(EXACT, self, other)
    }

    #[must_use]
    pub fn equals_ignore_field_ids(&self, other: &Field) -> bool {
        fields_match(SPARK_EQUALS, self, other)
    }
}

impl PartialEq for Field {
    fn eq(&self, other: &Self) -> bool {
        self.equals_exact(other)
    }
}

impl Eq for Field {}

impl Schema {
    #[must_use]
    pub fn equals_exact(&self, other: &Schema) -> bool {
        self.to_struct().equals_exact(&other.to_struct())
    }
}

impl PartialEq for Schema {
    fn eq(&self, other: &Self) -> bool {
        self.equals_exact(other)
    }
}

impl Eq for Schema {}

#[cfg(test)]
mod tests;
