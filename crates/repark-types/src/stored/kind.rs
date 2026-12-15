use repark_error::Error;
use repark_error::text::{Reader, Text, Token, Writer};

use super::invalid;
use crate::collate::Collation;
use crate::columns::{Field, FieldId, Metadata};
use crate::failure::{MAX_NESTING, too_deep};
use crate::logical::{
    CharLength, DataType, DayTimeField, DayTimeRange, DecimalType, GeographySrid, GeometrySrid,
    TimePrecision, YearMonthField, YearMonthRange,
};

enum Put<'a> {
    Type(&'a DataType),
    Field(&'a Field),
    Tail(&'a Field),
    Flag(bool),
    Close,
}

fn write_srid(w: &mut Writer, tag: &str, srid: Option<i32>) {
    w.open(tag);
    match srid {
        Some(code) => w.atom(code.to_string()),
        None => w.atom("-"),
    }
    w.close();
}

fn write_range(w: &mut Writer, tag: &str, start: &str, end: &str) {
    w.open(tag);
    w.atom(start);
    w.atom(end);
    w.close();
}

fn write_leaf(data_type: &DataType, w: &mut Writer) {
    match data_type {
        DataType::Null => w.atom("null"),
        DataType::Boolean => w.atom("boolean"),
        DataType::Byte => w.atom("byte"),
        DataType::Short => w.atom("short"),
        DataType::Integer => w.atom("int"),
        DataType::Long => w.atom("long"),
        DataType::Float => w.atom("float"),
        DataType::Double => w.atom("double"),
        DataType::Binary => w.atom("binary"),
        DataType::Date => w.atom("date"),
        DataType::Timestamp => w.atom("timestamp"),
        DataType::TimestampNtz => w.atom("timestamp_ntz"),
        DataType::TimestampNs => w.atom("timestamp_nanos"),
        DataType::TimestampTzNs => w.atom("timestamp_tz_nanos"),
        DataType::CalendarInterval => w.atom("calendar_interval"),
        DataType::Variant => w.atom("variant"),
        DataType::Decimal(decimal) => {
            w.open("decimal");
            w.atom(decimal.precision().to_string());
            w.atom(decimal.scale().to_string());
            w.close();
        }
        DataType::String(collation) if collation.is_utf8_binary() => w.atom("string"),
        DataType::String(collation) => {
            w.open("string");
            collation.write(w);
            w.close();
        }
        DataType::Char(length) | DataType::Varchar(length) => {
            let padded = matches!(data_type, DataType::Char(_));
            w.open(if padded { "char" } else { "varchar" });
            w.atom(length.get().to_string());
            w.close();
        }
        DataType::Time(precision) => {
            w.open("time");
            w.atom(precision.get().to_string());
            w.close();
        }
        DataType::YearMonthInterval(range) => {
            write_range(w, "year_month", range.start().word(), range.end().word());
        }
        DataType::DayTimeInterval(range) => {
            write_range(w, "day_time", range.start().word(), range.end().word());
        }
        DataType::Geometry(srid) => write_srid(w, "geometry", srid.get()),
        DataType::Geography(srid) => write_srid(w, "geography", srid.get()),
        DataType::Array { .. } | DataType::Map { .. } | DataType::Struct(_) => {}
    }
}

fn write_tail(field: &Field, w: &mut Writer) {
    field.nullable().write(w);
    if !field.metadata().is_empty() {
        w.field("metadata");
        field.metadata().write(w);
    }
    if let Some(id) = field.id() {
        w.field("id");
        id.get().write(w);
    }
    w.close();
}

fn write_from(first: Put<'_>, w: &mut Writer) {
    let mut steps = vec![first];
    while let Some(step) = steps.pop() {
        match step {
            Put::Type(DataType::Array {
                element,
                contains_null,
            }) => {
                w.open("array");
                steps.extend([Put::Close, Put::Flag(*contains_null), Put::Type(element)]);
            }
            Put::Type(DataType::Map {
                key,
                value,
                value_contains_null,
            }) => {
                w.open("map");
                steps.extend([
                    Put::Close,
                    Put::Flag(*value_contains_null),
                    Put::Type(value),
                    Put::Type(key),
                ]);
            }
            Put::Type(DataType::Struct(fields)) => {
                w.open("struct");
                steps.push(Put::Close);
                steps.extend(fields.iter().rev().map(Put::Field));
            }
            Put::Type(leaf) => write_leaf(leaf, w),
            Put::Field(field) => {
                w.open("field");
                w.string(field.name());
                steps.extend([Put::Tail(field), Put::Type(field.data_type())]);
            }
            Put::Tail(field) => write_tail(field, w),
            Put::Flag(flag) => flag.write(w),
            Put::Close => w.close(),
        }
    }
}

fn year_month_field(r: &Reader, word: &str) -> Result<YearMonthField, Error> {
    match word {
        "year" => Ok(YearMonthField::Year),
        "month" => Ok(YearMonthField::Month),
        other => Err(r.error(&format!("unknown interval field {other}"))),
    }
}

fn day_time_field(r: &Reader, word: &str) -> Result<DayTimeField, Error> {
    match word {
        "day" => Ok(DayTimeField::Day),
        "hour" => Ok(DayTimeField::Hour),
        "minute" => Ok(DayTimeField::Minute),
        "second" => Ok(DayTimeField::Second),
        other => Err(r.error(&format!("unknown interval field {other}"))),
    }
}

pub(super) fn read_year_month(r: &mut Reader) -> Result<YearMonthRange, Error> {
    let start = r.atom()?;
    let end = r.atom()?;
    let range = YearMonthRange::new(year_month_field(r, &start)?, year_month_field(r, &end)?);
    range.map_err(|e| invalid(r, "interval range", e))
}

pub(super) fn read_day_time(r: &mut Reader) -> Result<DayTimeRange, Error> {
    let start = r.atom()?;
    let end = r.atom()?;
    let range = DayTimeRange::new(day_time_field(r, &start)?, day_time_field(r, &end)?);
    range.map_err(|e| invalid(r, "interval range", e))
}

fn leaf_word(r: &Reader, word: &str) -> Result<DataType, Error> {
    Ok(match word {
        "null" => DataType::Null,
        "boolean" => DataType::Boolean,
        "byte" => DataType::Byte,
        "short" => DataType::Short,
        "int" => DataType::Integer,
        "long" => DataType::Long,
        "float" => DataType::Float,
        "double" => DataType::Double,
        "binary" => DataType::Binary,
        "date" => DataType::Date,
        "timestamp" => DataType::Timestamp,
        "timestamp_ntz" => DataType::TimestampNtz,
        "timestamp_nanos" => DataType::TimestampNs,
        "timestamp_tz_nanos" => DataType::TimestampTzNs,
        "calendar_interval" => DataType::CalendarInterval,
        "variant" => DataType::Variant,
        "string" => DataType::string(),
        other => return Err(r.error(&format!("unknown type {other}"))),
    })
}

fn read_srid(r: &mut Reader, tag: &str) -> Result<DataType, Error> {
    let code = Option::<i64>::read(r)?;
    if tag == "geometry" {
        let srid = match code {
            Some(code) => GeometrySrid::code(code).map_err(|e| invalid(r, "srid", e))?,
            None => GeometrySrid::any(),
        };
        return Ok(DataType::Geometry(srid));
    }
    let srid = match code {
        Some(code) => GeographySrid::code(code).map_err(|e| invalid(r, "srid", e))?,
        None => GeographySrid::any(),
    };
    Ok(DataType::Geography(srid))
}

fn leaf_group(r: &mut Reader, tag: &str) -> Result<DataType, Error> {
    let data_type = match tag {
        "decimal" => {
            let precision = u32::read(r)?;
            let scale = u32::read(r)?;
            DecimalType::new(precision, scale)
                .map(DataType::Decimal)
                .map_err(|e| invalid(r, "decimal", e))?
        }
        "string" => DataType::String(Collation::read(r)?),
        "char" | "varchar" => {
            let length = CharLength::new(u64::read(r)?).map_err(|e| invalid(r, "length", e))?;
            if tag == "char" {
                DataType::Char(length)
            } else {
                DataType::Varchar(length)
            }
        }
        "time" => TimePrecision::new(u32::read(r)?)
            .map(DataType::Time)
            .map_err(|e| invalid(r, "time precision", e))?,
        "year_month" => DataType::YearMonthInterval(read_year_month(r)?),
        "day_time" => DataType::DayTimeInterval(read_day_time(r)?),
        "geometry" | "geography" => read_srid(r, tag)?,
        other => return Err(r.error(&format!("unknown type ({other}"))),
    };
    r.close()?;
    Ok(data_type)
}

enum Frame {
    Array,
    MapKey,
    MapValue(DataType),
    Field { done: Vec<Field>, name: String },
}

fn next_field(r: &mut Reader) -> Result<Option<String>, Error> {
    if matches!(r.peek(), Some(Token::Open)) {
        r.open("field")?;
        return r.string().map(Some);
    }
    r.close()?;
    Ok(None)
}

fn field_tail(r: &mut Reader, name: String, data_type: DataType) -> Result<Field, Error> {
    let mut field = Field::new(name, data_type, bool::read(r)?);
    if matches!(r.peek(), Some(Token::Atom(atom)) if atom == ":metadata") {
        r.field("metadata")?;
        let metadata = Metadata::read(r)?;
        if metadata.is_empty() {
            return Err(r.error("empty metadata is written as none"));
        }
        field = field
            .with_metadata(metadata)
            .map_err(|e| invalid(r, "field", e))?;
    }
    if matches!(r.peek(), Some(Token::Atom(atom)) if atom == ":id") {
        r.field("id")?;
        field = field.with_id(FieldId::new(i32::read(r)?));
    }
    r.close()?;
    Ok(field)
}

fn open_type(r: &mut Reader, frames: &mut Vec<Frame>) -> Result<Option<DataType>, Error> {
    if matches!(r.peek(), Some(Token::Atom(_))) {
        let word = r.atom()?;
        return leaf_word(r, &word).map(Some);
    }
    let tag = r.open_any()?;
    match tag.as_str() {
        "array" => frames.push(Frame::Array),
        "map" => frames.push(Frame::MapKey),
        "struct" => match next_field(r)? {
            Some(name) => frames.push(Frame::Field {
                done: Vec::new(),
                name,
            }),
            None => return Ok(Some(DataType::Struct(Vec::new()))),
        },
        other => return leaf_group(r, other).map(Some),
    }
    if frames.len() > MAX_NESTING {
        return Err(invalid(r, "type", too_deep()));
    }
    Ok(None)
}

pub(super) fn read_type(r: &mut Reader) -> Result<DataType, Error> {
    let mut frames: Vec<Frame> = Vec::new();
    'read: loop {
        let mut value = loop {
            if let Some(done) = open_type(r, &mut frames)? {
                break done;
            }
        };
        loop {
            match frames.pop() {
                None => return Ok(value),
                Some(Frame::Array) => {
                    let contains_null = bool::read(r)?;
                    r.close()?;
                    value = DataType::array(value, contains_null);
                }
                Some(Frame::MapKey) => {
                    frames.push(Frame::MapValue(value));
                    continue 'read;
                }
                Some(Frame::MapValue(key)) => {
                    let value_contains_null = bool::read(r)?;
                    r.close()?;
                    value = DataType::map(key, value, value_contains_null);
                }
                Some(Frame::Field { mut done, name }) => {
                    done.push(field_tail(r, name, value)?);
                    match next_field(r)? {
                        Some(name) => {
                            frames.push(Frame::Field { done, name });
                            continue 'read;
                        }
                        None => value = DataType::Struct(done),
                    }
                }
            }
        }
    }
}

impl Text for DataType {
    fn write(&self, w: &mut Writer) {
        write_from(Put::Type(self), w);
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        read_type(r)
    }
}

impl Text for Field {
    fn write(&self, w: &mut Writer) {
        write_from(Put::Field(self), w);
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        r.open("field")?;
        let name = r.string()?;
        let data_type = read_type(r)?;
        field_tail(r, name, data_type)
    }
}
