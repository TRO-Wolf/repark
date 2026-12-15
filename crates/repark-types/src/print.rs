use crate::columns::Field;
use crate::logical::{DataType, DayTimeRange, GeographySrid, GeometrySrid, YearMonthRange};

pub const DEFAULT_MAX_TO_STRING_FIELDS: usize = 25;

#[derive(Clone, Copy)]
enum Form {
    Simple(usize),
    Catalog,
    Sql,
}

enum Piece<'a> {
    Text(String),
    Fixed(&'static str),
    Type(&'a DataType),
}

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

fn leaf_simple(data_type: &DataType) -> String {
    match data_type {
        DataType::Byte => "tinyint".to_string(),
        DataType::Short => "smallint".to_string(),
        DataType::Integer => "int".to_string(),
        DataType::Long => "bigint".to_string(),
        DataType::Null
        | DataType::Boolean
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
        | DataType::Geography(_) => data_type.type_name(),
    }
}

fn leaf_sql(data_type: &DataType) -> String {
    match data_type {
        DataType::Decimal(d) => format!("DECIMAL({},{})", d.precision(), d.scale()),
        DataType::Null
        | DataType::Boolean
        | DataType::Byte
        | DataType::Short
        | DataType::Integer
        | DataType::Long
        | DataType::Float
        | DataType::Double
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
        | DataType::Geography(_) => leaf_simple(data_type).to_ascii_uppercase(),
    }
}

fn field_sql<'a>(field: &'a Field, out: &mut Vec<Piece<'a>>) {
    out.push(Piece::Text(format!("{}: ", quote_if_needed(field.name()))));
    out.push(Piece::Type(field.data_type()));
    let mut tail = String::new();
    if !field.nullable() {
        tail.push_str(" NOT NULL");
    }
    if let Some(comment) = field.comment() {
        tail.push_str(" COMMENT '");
        tail.push_str(&escape_comment(comment));
        tail.push('\'');
    }
    if !tail.is_empty() {
        out.push(Piece::Text(tail));
    }
}

fn struct_pieces<'a>(fields: &'a [Field], form: Form, out: &mut Vec<Piece<'a>>) {
    let (open, separator, shown) = match form {
        Form::Simple(max) => ("struct<", ",", max.min(fields.len())),
        Form::Catalog => ("struct<", ",", fields.len()),
        Form::Sql => ("STRUCT<", ", ", fields.len()),
    };
    out.push(Piece::Fixed(open));
    for (index, field) in fields.iter().take(shown).enumerate() {
        if index > 0 {
            out.push(Piece::Fixed(separator));
        }
        match form {
            Form::Sql => field_sql(field, out),
            Form::Simple(_) | Form::Catalog => {
                out.push(Piece::Text(format!("{}:", field.name())));
                out.push(Piece::Type(field.data_type()));
            }
        }
    }
    if shown < fields.len() {
        let rest = fields.len() - shown;
        let lead = if shown == 0 { "" } else { "," };
        out.push(Piece::Text(format!("{lead}... {rest} more fields")));
    }
    out.push(Piece::Fixed(">"));
}

fn expand<'a>(data_type: &'a DataType, form: Form, out: &mut Vec<Piece<'a>>) {
    let sql = matches!(form, Form::Sql);
    match data_type {
        DataType::Array { element, .. } => {
            out.push(Piece::Fixed(if sql { "ARRAY<" } else { "array<" }));
            out.push(Piece::Type(element));
            out.push(Piece::Fixed(">"));
        }
        DataType::Map { key, value, .. } => {
            out.push(Piece::Fixed(if sql { "MAP<" } else { "map<" }));
            out.push(Piece::Type(key));
            out.push(Piece::Fixed(if sql { ", " } else { "," }));
            out.push(Piece::Type(value));
            out.push(Piece::Fixed(">"));
        }
        DataType::Struct(fields) => struct_pieces(fields, form, out),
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
        | DataType::Variant
        | DataType::Geometry(_)
        | DataType::Geography(_) => out.push(Piece::Text(if sql {
            leaf_sql(data_type)
        } else {
            leaf_simple(data_type)
        })),
    }
}

fn render<'a>(start: Vec<Piece<'a>>, form: Form) -> String {
    let mut text = String::new();
    let mut stack: Vec<Piece<'a>> = start.into_iter().rev().collect();
    let mut parts: Vec<Piece<'a>> = Vec::new();
    while let Some(piece) = stack.pop() {
        match piece {
            Piece::Text(part) => text.push_str(&part),
            Piece::Fixed(part) => text.push_str(part),
            Piece::Type(data_type) => {
                expand(data_type, form, &mut parts);
                stack.extend(parts.drain(..).rev());
            }
        }
    }
    text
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
            Self::TimestampNs => "timestamp_ns".to_string(),
            Self::TimestampTzNs => "timestamptz_ns".to_string(),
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
        render(vec![Piece::Type(self)], Form::Simple(max_fields))
    }

    #[must_use]
    pub fn catalog_string(&self) -> String {
        render(vec![Piece::Type(self)], Form::Catalog)
    }

    #[must_use]
    pub fn sql(&self) -> String {
        render(vec![Piece::Type(self)], Form::Sql)
    }
}

impl Field {
    #[must_use]
    pub fn sql(&self) -> String {
        let mut start = Vec::new();
        field_sql(self, &mut start);
        render(start, Form::Sql)
    }
}

#[cfg(test)]
mod tests;
