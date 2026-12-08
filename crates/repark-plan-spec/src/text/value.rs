use super::read::Token;
use super::{Reader, Text, Writer, read_double};
use repark_error::Error;
use repark_types::{
    ArrayValue, CalendarIntervalValue, CharLength, CharValue, Collation, DataType, DayTimeField,
    DayTimeRange, DayTimeValue, DecimalType, DecimalValue, Field, FieldId, GeographySrid,
    GeometrySrid, MapValue, Metadata, MetadataValue, Scalar, StructValue, TimePrecision, TimeValue,
    YearMonthField, YearMonthRange, YearMonthValue,
};

fn invalid(r: &Reader, what: &str, error: &impl std::fmt::Debug) -> Error {
    r.error(&format!("invalid {what}: {error:?}"))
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

fn read_year_month(r: &mut Reader) -> Result<YearMonthRange, Error> {
    let start = r.atom()?;
    let end = r.atom()?;
    let range = YearMonthRange::new(year_month_field(r, &start)?, year_month_field(r, &end)?);
    range.map_err(|e| invalid(r, "interval range", &e))
}

fn read_day_time(r: &mut Reader) -> Result<DayTimeRange, Error> {
    let start = r.atom()?;
    let end = r.atom()?;
    let range = DayTimeRange::new(day_time_field(r, &start)?, day_time_field(r, &end)?);
    range.map_err(|e| invalid(r, "interval range", &e))
}

fn write_srid(w: &mut Writer, tag: &str, srid: Option<i32>) {
    w.open(tag);
    match srid {
        Some(code) => w.atom(code.to_string()),
        None => w.atom("-"),
    }
    w.close();
}

impl Text for DataType {
    fn write(&self, w: &mut Writer) {
        match self {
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
                w.string(&collation.name());
                w.close();
            }
            DataType::Char(length) | DataType::Varchar(length) => {
                w.open(if matches!(self, DataType::Char(_)) {
                    "char"
                } else {
                    "varchar"
                });
                w.atom(length.get().to_string());
                w.close();
            }
            DataType::Time(precision) => {
                w.open("time");
                w.atom(precision.get().to_string());
                w.close();
            }
            DataType::YearMonthInterval(range) => {
                w.open("year_month");
                w.atom(range.start().word());
                w.atom(range.end().word());
                w.close();
            }
            DataType::DayTimeInterval(range) => {
                w.open("day_time");
                w.atom(range.start().word());
                w.atom(range.end().word());
                w.close();
            }
            DataType::Array {
                element,
                contains_null,
            } => {
                w.open("array");
                element.write(w);
                contains_null.write(w);
                w.close();
            }
            DataType::Map {
                key,
                value,
                value_contains_null,
            } => {
                w.open("map");
                key.write(w);
                value.write(w);
                value_contains_null.write(w);
                w.close();
            }
            DataType::Struct(fields) => {
                w.open("struct");
                for field in fields {
                    field.write(w);
                }
                w.close();
            }
            DataType::Geometry(srid) => write_srid(w, "geometry", srid.get()),
            DataType::Geography(srid) => write_srid(w, "geography", srid.get()),
        }
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        if matches!(r.peek(), Some(Token::Atom(_))) {
            let atom = r.atom()?;
            return match atom.as_str() {
                "null" => Ok(DataType::Null),
                "boolean" => Ok(DataType::Boolean),
                "byte" => Ok(DataType::Byte),
                "short" => Ok(DataType::Short),
                "int" => Ok(DataType::Integer),
                "long" => Ok(DataType::Long),
                "float" => Ok(DataType::Float),
                "double" => Ok(DataType::Double),
                "binary" => Ok(DataType::Binary),
                "date" => Ok(DataType::Date),
                "timestamp" => Ok(DataType::Timestamp),
                "timestamp_ntz" => Ok(DataType::TimestampNtz),
                "calendar_interval" => Ok(DataType::CalendarInterval),
                "variant" => Ok(DataType::Variant),
                "string" => Ok(DataType::string()),
                other => Err(r.error(&format!("unknown type {other}"))),
            };
        }
        let tag = r.open_any()?;
        let data_type = match tag.as_str() {
            "decimal" => {
                let precision = u32::read(r)?;
                let scale = u32::read(r)?;
                DecimalType::new(precision, scale)
                    .map(DataType::Decimal)
                    .map_err(|e| invalid(r, "decimal", &e))?
            }
            "string" => {
                let name = r.string()?;
                Collation::from_name(&name)
                    .map(DataType::String)
                    .map_err(|e| invalid(r, "collation", &e))?
            }
            "char" | "varchar" => {
                let length =
                    CharLength::new(u64::read(r)?).map_err(|e| invalid(r, "length", &e))?;
                if tag == "char" {
                    DataType::Char(length)
                } else {
                    DataType::Varchar(length)
                }
            }
            "time" => TimePrecision::new(u32::read(r)?)
                .map(DataType::Time)
                .map_err(|e| invalid(r, "time precision", &e))?,
            "year_month" => DataType::YearMonthInterval(read_year_month(r)?),
            "day_time" => DataType::DayTimeInterval(read_day_time(r)?),
            "array" => {
                let element = DataType::read(r)?;
                DataType::array(element, bool::read(r)?)
            }
            "map" => {
                let key = DataType::read(r)?;
                let value = DataType::read(r)?;
                DataType::map(key, value, bool::read(r)?)
            }
            "struct" => {
                let mut fields = Vec::new();
                while matches!(r.peek(), Some(Token::Open)) {
                    fields.push(Field::read(r)?);
                }
                DataType::Struct(fields)
            }
            "geometry" => {
                let code = Option::<i64>::read(r)?;
                let srid = match code {
                    Some(code) => GeometrySrid::code(code).map_err(|e| invalid(r, "srid", &e))?,
                    None => GeometrySrid::any(),
                };
                DataType::Geometry(srid)
            }
            "geography" => {
                let code = Option::<i64>::read(r)?;
                let srid = match code {
                    Some(code) => GeographySrid::code(code).map_err(|e| invalid(r, "srid", &e))?,
                    None => GeographySrid::any(),
                };
                DataType::Geography(srid)
            }
            other => return Err(r.error(&format!("unknown type ({other}"))),
        };
        r.close()?;
        Ok(data_type)
    }
}

impl Text for Field {
    fn write(&self, w: &mut Writer) {
        w.open("field");
        w.string(self.name());
        self.data_type().write(w);
        self.nullable().write(w);
        if !self.metadata().is_empty() {
            w.field("metadata");
            self.metadata().write(w);
        }
        if let Some(id) = self.id() {
            w.field("id");
            id.get().write(w);
        }
        w.close();
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        r.open("field")?;
        let name = r.string()?;
        let data_type = DataType::read(r)?;
        let mut field = Field::new(name, data_type, bool::read(r)?);
        if matches!(r.peek(), Some(Token::Atom(atom)) if atom == ":metadata") {
            r.field("metadata")?;
            field = field.with_metadata(Metadata::read(r)?);
        }
        if matches!(r.peek(), Some(Token::Atom(atom)) if atom == ":id") {
            r.field("id")?;
            field = field.with_id(FieldId::new(i32::read(r)?));
        }
        r.close()?;
        Ok(field)
    }
}

impl Text for Metadata {
    fn write(&self, w: &mut Writer) {
        w.open_list();
        for (key, value) in self.iter() {
            w.open("entry");
            w.string(key);
            value.write(w);
            w.close();
        }
        w.close();
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        r.expect(&Token::ListOpen)?;
        let mut metadata = Metadata::new();
        while !r.list_end() {
            r.open("entry")?;
            let key = r.string()?;
            metadata = metadata.with(key, MetadataValue::read(r)?);
            r.close()?;
        }
        Ok(metadata)
    }
}

impl Text for MetadataValue {
    fn write(&self, w: &mut Writer) {
        match self {
            MetadataValue::Null => w.atom("null"),
            MetadataValue::Boolean(value) => value.write(w),
            MetadataValue::Long(value) => {
                w.open("long");
                value.write(w);
                w.close();
            }
            MetadataValue::Double(value) => {
                w.open("double");
                value.write(w);
                w.close();
            }
            MetadataValue::String(value) => w.string(value),
            MetadataValue::Metadata(value) => {
                w.open("metadata");
                value.write(w);
                w.close();
            }
            MetadataValue::Array(values) => {
                w.open("array");
                values.write(w);
                w.close();
            }
        }
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        match r.peek() {
            Some(Token::Str(_)) => return r.string().map(MetadataValue::String),
            Some(Token::Atom(atom)) if atom == "null" => {
                r.atom()?;
                return Ok(MetadataValue::Null);
            }
            Some(Token::Atom(_)) => return bool::read(r).map(MetadataValue::Boolean),
            Some(_) | None => {}
        }
        let tag = r.open_any()?;
        let value = match tag.as_str() {
            "long" => MetadataValue::Long(i64::read(r)?),
            "double" => MetadataValue::Double(read_double(r)?),
            "metadata" => MetadataValue::Metadata(Metadata::read(r)?),
            "array" => MetadataValue::Array(Vec::read(r)?),
            other => return Err(r.error(&format!("unknown metadata value ({other}"))),
        };
        r.close()?;
        Ok(value)
    }
}

fn write_tagged(w: &mut Writer, tag: &str, atoms: &[String]) {
    w.open(tag);
    for atom in atoms {
        w.atom(atom.clone());
    }
    w.close();
}

fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(char::from_digit(u32::from(byte >> 4), 16).unwrap_or('0'));
        out.push(char::from_digit(u32::from(byte & 15), 16).unwrap_or('0'));
    }
    out
}

fn unhex(r: &Reader, text: &str) -> Result<Vec<u8>, Error> {
    if !text.len().is_multiple_of(2) {
        return Err(r.error("odd hex length"));
    }
    (0..text.len())
        .step_by(2)
        .map(|at| {
            text.get(at..at + 2)
                .and_then(|pair| u8::from_str_radix(pair, 16).ok())
                .ok_or_else(|| r.error("bad hex"))
        })
        .collect()
}

fn write_nested(value: &Scalar, w: &mut Writer) {
    if let Scalar::Array(array) = value {
        w.open("array");
        value.data_type().write(w);
        w.open_list();
        for element in array.elements() {
            element.write(w);
        }
        w.close();
        w.close();
    } else if let Scalar::Map(map) = value {
        w.open("map");
        value.data_type().write(w);
        w.open_list();
        for (key, item) in map.entries() {
            w.open("entry");
            key.write(w);
            item.write(w);
            w.close();
        }
        w.close();
        w.close();
    } else if let Scalar::Struct(structure) = value {
        w.open("struct");
        value.data_type().write(w);
        structure.values().to_vec().write(w);
        w.close();
    }
}

impl Text for Scalar {
    fn write(&self, w: &mut Writer) {
        match self {
            Scalar::Null(data_type) => {
                w.open("null");
                data_type.write(w);
                w.close();
            }
            Scalar::Boolean(value) => value.write(w),
            Scalar::Byte(value) => write_tagged(w, "byte", &[value.to_string()]),
            Scalar::Short(value) => write_tagged(w, "short", &[value.to_string()]),
            Scalar::Integer(value) => write_tagged(w, "int", &[value.to_string()]),
            Scalar::Long(value) => write_tagged(w, "long", &[value.to_string()]),
            Scalar::Float(value) => {
                let text = if value.is_nan() {
                    format!("nan:{:08x}", value.to_bits())
                } else {
                    format!("{value:?}")
                };
                write_tagged(w, "float", &[text]);
            }
            Scalar::Double(value) => {
                write_tagged(w, "double", &[super::double_text(*value)]);
            }
            Scalar::Decimal(value) => write_tagged(
                w,
                "decimal",
                &[
                    value.data_type().precision().to_string(),
                    value.data_type().scale().to_string(),
                    value.unscaled().to_string(),
                ],
            ),
            Scalar::String(text, collation) if collation.is_utf8_binary() => w.string(text),
            Scalar::String(text, collation) => {
                w.open("string");
                w.string(text);
                w.string(&collation.name());
                w.close();
            }
            Scalar::Char(value) => {
                let padded = matches!(self.data_type(), DataType::Char(_));
                w.open(if padded { "char" } else { "varchar" });
                w.atom(value.length().get().to_string());
                w.string(value.text());
                w.close();
            }
            Scalar::Binary(bytes) => {
                w.open("binary");
                w.string(&hex(bytes));
                w.close();
            }
            Scalar::Date(days) => write_tagged(w, "date", &[days.to_string()]),
            Scalar::Timestamp(micros) => write_tagged(w, "timestamp", &[micros.to_string()]),
            Scalar::TimestampNtz(micros) => {
                write_tagged(w, "timestamp_ntz", &[micros.to_string()]);
            }
            Scalar::Time(value) => {
                let precision = if let DataType::Time(precision) = self.data_type() {
                    precision.get()
                } else {
                    repark_types::DEFAULT_TIME_PRECISION
                };
                write_tagged(
                    w,
                    "time",
                    &[precision.to_string(), value.nanos().to_string()],
                );
            }
            Scalar::CalendarInterval(value) => write_tagged(
                w,
                "calendar_interval",
                &[
                    value.months.to_string(),
                    value.days.to_string(),
                    value.micros.to_string(),
                ],
            ),
            Scalar::YearMonthInterval(value) => write_tagged(
                w,
                "year_month",
                &[
                    value.range().start().word().to_string(),
                    value.range().end().word().to_string(),
                    value.months().to_string(),
                ],
            ),
            Scalar::DayTimeInterval(value) => write_tagged(
                w,
                "day_time",
                &[
                    value.range().start().word().to_string(),
                    value.range().end().word().to_string(),
                    value.micros().to_string(),
                ],
            ),
            Scalar::Array(_) | Scalar::Map(_) | Scalar::Struct(_) => write_nested(self, w),
        }
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        match r.peek() {
            Some(Token::Str(_)) => return r.string().map(Scalar::string),
            Some(Token::Atom(_)) => return bool::read(r).map(Scalar::Boolean),
            Some(_) | None => {}
        }
        let tag = r.open_any()?;
        let value = read_tagged(r, &tag)?;
        r.close()?;
        Ok(value)
    }
}

fn number<T: std::str::FromStr>(r: &mut Reader) -> Result<T, Error> {
    let atom = r.atom()?;
    atom.parse::<T>()
        .map_err(|_| r.error(&format!("expected a number, found {atom}")))
}

fn read_float(r: &mut Reader) -> Result<f32, Error> {
    let atom = r.atom()?;
    if let Some(bits) = atom.strip_prefix("nan:") {
        return u32::from_str_radix(bits, 16)
            .map(f32::from_bits)
            .map_err(|_| r.error("bad NaN bits"));
    }
    atom.parse::<f32>()
        .map_err(|_| r.error(&format!("expected a number, found {atom}")))
}

fn read_decimal(r: &mut Reader) -> Result<Scalar, Error> {
    let precision = number(r)?;
    let scale = number(r)?;
    let unscaled = number(r)?;
    let decimal = DecimalType::new(precision, scale).map_err(|e| invalid(r, "decimal", &e))?;
    DecimalValue::new(unscaled, decimal)
        .map(Scalar::Decimal)
        .map_err(|e| invalid(r, "decimal", &e))
}

fn read_char(r: &mut Reader, tag: &str) -> Result<Scalar, Error> {
    let length = CharLength::new(number(r)?).map_err(|e| invalid(r, "length", &e))?;
    let text = r.string()?;
    let value = if tag == "char" {
        CharValue::char(&text, length)
    } else {
        CharValue::varchar(&text, length)
    };
    value
        .map(Scalar::Char)
        .map_err(|e| invalid(r, "char value", &e))
}

fn read_interval(r: &mut Reader, tag: &str) -> Result<Scalar, Error> {
    if tag == "year_month" {
        let range = read_year_month(r)?;
        let months = number(r)?;
        return YearMonthValue::new(months, range)
            .map(Scalar::YearMonthInterval)
            .map_err(|e| invalid(r, "interval", &e));
    }
    let range = read_day_time(r)?;
    let micros = number(r)?;
    DayTimeValue::new(micros, range)
        .map(Scalar::DayTimeInterval)
        .map_err(|e| invalid(r, "interval", &e))
}

fn read_tagged(r: &mut Reader, tag: &str) -> Result<Scalar, Error> {
    let value = match tag {
        "null" => Scalar::Null(DataType::read(r)?),
        "byte" => Scalar::Byte(number(r)?),
        "short" => Scalar::Short(number(r)?),
        "int" => Scalar::Integer(number(r)?),
        "long" => Scalar::Long(number(r)?),
        "float" => Scalar::Float(read_float(r)?),
        "double" => Scalar::Double(read_double(r)?),
        "decimal" => read_decimal(r)?,
        "string" => {
            let text = r.string()?;
            let collation =
                Collation::from_name(&r.string()?).map_err(|e| invalid(r, "collation", &e))?;
            Scalar::String(text, collation)
        }
        "char" | "varchar" => read_char(r, tag)?,
        "binary" => {
            let text = r.string()?;
            Scalar::Binary(unhex(r, &text)?)
        }
        "date" => Scalar::Date(number(r)?),
        "timestamp" => Scalar::Timestamp(number(r)?),
        "timestamp_ntz" => Scalar::TimestampNtz(number(r)?),
        "time" => {
            let precision =
                TimePrecision::new(number(r)?).map_err(|e| invalid(r, "precision", &e))?;
            let nanos = number(r)?;
            Scalar::Time(TimeValue::new(nanos, precision).map_err(|e| invalid(r, "time", &e))?)
        }
        "calendar_interval" => Scalar::CalendarInterval(CalendarIntervalValue {
            months: number(r)?,
            days: number(r)?,
            micros: number(r)?,
        }),
        "year_month" | "day_time" => read_interval(r, tag)?,
        "array" | "map" | "struct" => read_nested(r, tag)?,
        other => return Err(r.error(&format!("unknown literal ({other}"))),
    };
    Ok(value)
}

fn read_nested(r: &mut Reader, tag: &str) -> Result<Scalar, Error> {
    let data_type = DataType::read(r)?;
    match (tag, &data_type) {
        (
            "array",
            DataType::Array {
                element,
                contains_null,
            },
        ) => {
            let elements = Vec::<Scalar>::read(r)?;
            ArrayValue::new(element.as_ref().clone(), *contains_null, elements)
                .map(Scalar::Array)
                .map_err(|e| invalid(r, "array", &e))
        }
        (
            "map",
            DataType::Map {
                key,
                value,
                value_contains_null,
            },
        ) => {
            r.expect(&Token::ListOpen)?;
            let mut entries = Vec::new();
            while !r.list_end() {
                r.open("entry")?;
                let entry_key = Scalar::read(r)?;
                let entry_value = Scalar::read(r)?;
                r.close()?;
                entries.push((entry_key, entry_value));
            }
            MapValue::new(
                key.as_ref().clone(),
                value.as_ref().clone(),
                *value_contains_null,
                entries,
            )
            .map(Scalar::Map)
            .map_err(|e| invalid(r, "map", &e))
        }
        ("struct", DataType::Struct(fields)) => {
            let values = Vec::<Scalar>::read(r)?;
            StructValue::new(fields.clone(), values)
                .map(Scalar::Struct)
                .map_err(|e| invalid(r, "struct", &e))
        }
        (_, other) => Err(r.error(&format!("literal ({tag} has type {other:?}"))),
    }
}
