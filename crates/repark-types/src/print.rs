use crate::columns::Field;
use crate::logical::{DataType, DayTimeRange, GeographySrid, GeometrySrid, YearMonthRange};

pub const DEFAULT_MAX_TO_STRING_FIELDS: usize = 25;

fn interval_name(start: &str, end: &str) -> String {
    if start == end {
        format!("interval {start}")
    } else {
        format!("interval {start} to {end}")
    }
}

fn year_month_name(range: YearMonthRange) -> String {
    interval_name(range.start().word(), range.end().word())
}

fn day_time_name(range: DayTimeRange) -> String {
    interval_name(range.start().word(), range.end().word())
}

fn srid_text(srid: Option<i32>) -> String {
    srid.map_or_else(|| "any".to_string(), |code| code.to_string())
}

fn geometry_name(srid: GeometrySrid) -> String {
    format!("geometry({})", srid_text(srid.get()))
}

fn geography_name(srid: GeographySrid) -> String {
    format!("geography({})", srid_text(srid.get()))
}

#[must_use]
pub fn quote_if_needed(name: &str) -> String {
    let mut chars = name.chars();
    let plain = chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_');
    if plain {
        name.to_string()
    } else {
        format!("`{}`", name.replace('`', "``"))
    }
}

fn escape_comment(comment: &str) -> String {
    comment.replace('\'', "\\'")
}

impl DataType {
    #[must_use]
    pub fn type_name(&self) -> String {
        match self {
            Self::Null => "void".to_string(),
            Self::Boolean => "boolean".to_string(),
            Self::Byte => "byte".to_string(),
            Self::Short => "short".to_string(),
            Self::Integer => "integer".to_string(),
            Self::Long => "long".to_string(),
            Self::Float => "float".to_string(),
            Self::Double => "double".to_string(),
            Self::Decimal(d) => format!("decimal({},{})", d.precision(), d.scale()),
            Self::String(c) if c.is_utf8_binary() => "string".to_string(),
            Self::String(c) => format!("string collate {}", c.name()),
            Self::Char(n) => format!("char({})", n.get()),
            Self::Varchar(n) => format!("varchar({})", n.get()),
            Self::Binary => "binary".to_string(),
            Self::Date => "date".to_string(),
            Self::Timestamp => "timestamp".to_string(),
            Self::TimestampNtz => "timestamp_ntz".to_string(),
            Self::Time(p) => format!("time({})", p.get()),
            Self::CalendarInterval => "interval".to_string(),
            Self::YearMonthInterval(r) => year_month_name(*r),
            Self::DayTimeInterval(r) => day_time_name(*r),
            Self::Array { .. } => "array".to_string(),
            Self::Map { .. } => "map".to_string(),
            Self::Struct(_) => "struct".to_string(),
            Self::Variant => "variant".to_string(),
            Self::Geometry(s) => geometry_name(*s),
            Self::Geography(s) => geography_name(*s),
        }
    }

    #[must_use]
    pub fn simple_string(&self) -> String {
        self.simple_string_with(DEFAULT_MAX_TO_STRING_FIELDS)
    }

    #[must_use]
    pub fn simple_string_with(&self, max_fields: usize) -> String {
        match self {
            Self::Byte => "tinyint".to_string(),
            Self::Short => "smallint".to_string(),
            Self::Integer => "int".to_string(),
            Self::Long => "bigint".to_string(),
            Self::Array { element, .. } => {
                format!("array<{}>", element.simple_string_with(max_fields))
            }
            Self::Map { key, value, .. } => format!(
                "map<{},{}>",
                key.simple_string_with(max_fields),
                value.simple_string_with(max_fields)
            ),
            Self::Struct(fields) => struct_simple(fields, max_fields),
            Self::Null
            | Self::Boolean
            | Self::Float
            | Self::Double
            | Self::Decimal(_)
            | Self::String(_)
            | Self::Char(_)
            | Self::Varchar(_)
            | Self::Binary
            | Self::Date
            | Self::Timestamp
            | Self::TimestampNtz
            | Self::Time(_)
            | Self::CalendarInterval
            | Self::YearMonthInterval(_)
            | Self::DayTimeInterval(_)
            | Self::Variant
            | Self::Geometry(_)
            | Self::Geography(_) => self.type_name(),
        }
    }

    #[must_use]
    pub fn catalog_string(&self) -> String {
        match self {
            Self::Array { element, .. } => format!("array<{}>", element.catalog_string()),
            Self::Map { key, value, .. } => {
                format!("map<{},{}>", key.catalog_string(), value.catalog_string())
            }
            Self::Struct(fields) => {
                let parts: Vec<String> = fields
                    .iter()
                    .map(|f| format!("{}:{}", f.name(), f.data_type().catalog_string()))
                    .collect();
                format!("struct<{}>", parts.join(","))
            }
            Self::Null
            | Self::Boolean
            | Self::Byte
            | Self::Short
            | Self::Integer
            | Self::Long
            | Self::Float
            | Self::Double
            | Self::Decimal(_)
            | Self::String(_)
            | Self::Char(_)
            | Self::Varchar(_)
            | Self::Binary
            | Self::Date
            | Self::Timestamp
            | Self::TimestampNtz
            | Self::Time(_)
            | Self::CalendarInterval
            | Self::YearMonthInterval(_)
            | Self::DayTimeInterval(_)
            | Self::Variant
            | Self::Geometry(_)
            | Self::Geography(_) => self.simple_string(),
        }
    }

    #[must_use]
    pub fn sql(&self) -> String {
        match self {
            Self::Decimal(d) => format!("DECIMAL({},{})", d.precision(), d.scale()),
            Self::Array { element, .. } => format!("ARRAY<{}>", element.sql()),
            Self::Map { key, value, .. } => format!("MAP<{}, {}>", key.sql(), value.sql()),
            Self::Struct(fields) => {
                let parts: Vec<String> = fields.iter().map(Field::sql).collect();
                format!("STRUCT<{}>", parts.join(", "))
            }
            Self::Null
            | Self::Boolean
            | Self::Byte
            | Self::Short
            | Self::Integer
            | Self::Long
            | Self::Float
            | Self::Double
            | Self::String(_)
            | Self::Char(_)
            | Self::Varchar(_)
            | Self::Binary
            | Self::Date
            | Self::Timestamp
            | Self::TimestampNtz
            | Self::Time(_)
            | Self::CalendarInterval
            | Self::YearMonthInterval(_)
            | Self::DayTimeInterval(_)
            | Self::Variant
            | Self::Geometry(_)
            | Self::Geography(_) => self.simple_string().to_ascii_uppercase(),
        }
    }
}

fn struct_simple(fields: &[Field], max_fields: usize) -> String {
    let shown: Vec<String> = fields
        .iter()
        .take(max_fields)
        .map(|f| {
            format!(
                "{}:{}",
                f.name(),
                f.data_type().simple_string_with(max_fields)
            )
        })
        .collect();
    if fields.len() <= max_fields {
        return format!("struct<{}>", shown.join(","));
    }
    let rest = fields.len() - max_fields;
    let sep = if max_fields == 0 { "" } else { "," };
    format!("struct<{}{sep}... {rest} more fields>", shown.join(","))
}

impl Field {
    #[must_use]
    pub fn sql(&self) -> String {
        let mut out = format!(
            "{}: {}",
            quote_if_needed(self.name()),
            self.data_type().sql()
        );
        if !self.nullable() {
            out.push_str(" NOT NULL");
        }
        if let Some(comment) = self.comment() {
            out.push_str(" COMMENT '");
            out.push_str(&escape_comment(comment));
            out.push('\'');
        }
        out
    }
}

#[cfg(test)]
mod tests;
