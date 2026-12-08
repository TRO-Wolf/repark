use repark_error::Error;
use repark_error::text::{Reader, Text, Token, Writer};

use super::invalid;
use super::kind::{read_day_time, read_year_month};
use crate::collate::Collation;
use crate::columns::Field;
use crate::failure::{MAX_NESTING, too_deep};
use crate::literal::{
    ArrayValue, CalendarIntervalValue, CharValue, DayTimeValue, DecimalValue, MapValue, Scalar,
    StructValue, TimeValue, YearMonthValue,
};
use crate::logical::{CharLength, DEFAULT_TIME_PRECISION, DataType, DecimalType, TimePrecision};

const TYPE_LEVEL_BYTES: usize = 8;

enum Put<'a> {
    Value(&'a Scalar),
    Entry(&'a Scalar, &'a Scalar),
    Close,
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

fn float_text(value: f32) -> String {
    if value.is_nan() {
        format!("nan:{:08x}", value.to_bits())
    } else {
        format!("{value:?}")
    }
}

fn write_char(value: &Scalar, text: &CharValue, w: &mut Writer) {
    w.reserve(text.padded_bytes());
    if w.is_over() {
        return;
    }
    let Ok(shown) = text.text() else {
        w.reserve(usize::MAX);
        return;
    };
    let padded = matches!(value.data_type(), DataType::Char(_));
    w.open(if padded { "char" } else { "varchar" });
    w.atom(text.length().get().to_string());
    w.string(&shown);
    w.close();
}

fn write_time(value: &Scalar, time: TimeValue, w: &mut Writer) {
    let precision = if let DataType::Time(precision) = value.data_type() {
        precision.get()
    } else {
        DEFAULT_TIME_PRECISION
    };
    let atoms = [precision.to_string(), time.nanos().to_string()];
    write_tagged(w, "time", &atoms);
}

fn open_nested_write(value: &Scalar, tag: &str, steps: &mut Vec<Put<'_>>, w: &mut Writer) {
    w.open(tag);
    value.data_type().write(w);
    w.open_list();
    steps.extend([Put::Close, Put::Close]);
}

fn put<'a>(value: &'a Scalar, steps: &mut Vec<Put<'a>>, w: &mut Writer) {
    match value {
        Scalar::Null(data_type) => {
            w.open("null");
            data_type.write(w);
            w.close();
        }
        Scalar::Boolean(flag) => flag.write(w),
        Scalar::Byte(v) => write_tagged(w, "byte", &[v.to_string()]),
        Scalar::Short(v) => write_tagged(w, "short", &[v.to_string()]),
        Scalar::Integer(v) => write_tagged(w, "int", &[v.to_string()]),
        Scalar::Long(v) => write_tagged(w, "long", &[v.to_string()]),
        Scalar::Float(v) => write_tagged(w, "float", &[float_text(*v)]),
        Scalar::Double(v) => {
            w.open("double");
            v.write(w);
            w.close();
        }
        Scalar::Decimal(v) => {
            let decimal = v.data_type();
            let atoms = [decimal.precision(), decimal.scale()].map(|n| n.to_string());
            write_tagged(
                w,
                "decimal",
                &[&atoms[..], &[v.unscaled().to_string()]].concat(),
            );
        }
        Scalar::Date(days) => write_tagged(w, "date", &[days.to_string()]),
        Scalar::Timestamp(micros) => write_tagged(w, "timestamp", &[micros.to_string()]),
        Scalar::TimestampNtz(micros) => write_tagged(w, "timestamp_ntz", &[micros.to_string()]),
        Scalar::CalendarInterval(v) => write_tagged(
            w,
            "calendar_interval",
            &[
                v.months.to_string(),
                v.days.to_string(),
                v.micros.to_string(),
            ],
        ),
        Scalar::YearMonthInterval(v) => {
            let range = [v.range().start().word(), v.range().end().word()];
            let atoms = [
                range[0].to_string(),
                range[1].to_string(),
                v.months().to_string(),
            ];
            write_tagged(w, "year_month", &atoms);
        }
        Scalar::DayTimeInterval(v) => {
            let range = [v.range().start().word(), v.range().end().word()];
            let atoms = [
                range[0].to_string(),
                range[1].to_string(),
                v.micros().to_string(),
            ];
            write_tagged(w, "day_time", &atoms);
        }
        Scalar::String(text, collation) if collation.is_utf8_binary() => w.string(text),
        Scalar::String(text, collation) => {
            w.open("string");
            w.string(text);
            collation.write(w);
            w.close();
        }
        Scalar::Char(text) => write_char(value, text, w),
        Scalar::Binary(bytes) => {
            w.open("binary");
            w.string(&hex(bytes));
            w.close();
        }
        Scalar::Time(time) => write_time(value, *time, w),
        Scalar::Array(array) => {
            open_nested_write(value, "array", steps, w);
            steps.extend(array.elements().iter().rev().map(Put::Value));
        }
        Scalar::Map(map) => {
            open_nested_write(value, "map", steps, w);
            steps.extend(map.entries().iter().rev().map(|(k, v)| Put::Entry(k, v)));
        }
        Scalar::Struct(structure) => {
            open_nested_write(value, "struct", steps, w);
            steps.extend(structure.values().iter().rev().map(Put::Value));
        }
    }
}

fn number<T: std::str::FromStr + ToString>(r: &mut Reader) -> Result<T, Error> {
    let atom = r.atom()?;
    atom.parse::<T>()
        .ok()
        .filter(|value| value.to_string() == atom)
        .ok_or_else(|| r.error(&format!("expected a number, found {atom}")))
}

fn read_float(r: &mut Reader) -> Result<f32, Error> {
    let atom = r.atom()?;
    let value = match atom.strip_prefix("nan:") {
        Some(bits) => u32::from_str_radix(bits, 16).ok().map(f32::from_bits),
        None => atom.parse::<f32>().ok(),
    };
    value
        .filter(|v| float_text(*v) == atom)
        .ok_or_else(|| r.error(&format!("expected a float, found {atom}")))
}

fn unhex(r: &Reader, text: &str) -> Result<Vec<u8>, Error> {
    if !text.len().is_multiple_of(2) {
        return Err(r.error("odd hex length"));
    }
    let bytes = (0..text.len())
        .step_by(2)
        .map(|at| {
            text.get(at..at + 2)
                .and_then(|pair| u8::from_str_radix(pair, 16).ok())
                .ok_or_else(|| r.error("bad hex"))
        })
        .collect::<Result<Vec<u8>, Error>>()?;
    if hex(&bytes) != text {
        return Err(r.error("hex digits are lowercase"));
    }
    Ok(bytes)
}

fn read_decimal(r: &mut Reader) -> Result<Scalar, Error> {
    let precision = number(r)?;
    let scale = number(r)?;
    let unscaled = number(r)?;
    let decimal = DecimalType::new(precision, scale).map_err(|e| invalid(r, "decimal", e))?;
    DecimalValue::new(unscaled, decimal)
        .map(Scalar::Decimal)
        .map_err(|e| invalid(r, "decimal", e))
}

fn read_char(r: &mut Reader, tag: &str) -> Result<Scalar, Error> {
    let length = CharLength::new(number(r)?).map_err(|e| invalid(r, "length", e))?;
    let text = r.string()?;
    let count = text.chars().count();
    let width = usize::try_from(length.get()).unwrap_or(usize::MAX);
    let value = if tag == "char" {
        if count != width {
            return Err(r.error("a char value is not as long as its length"));
        }
        CharValue::char(&text, length)
    } else {
        if count > width {
            return Err(r.error("a varchar value is longer than its length"));
        }
        CharValue::varchar(&text, length)
    };
    value
        .map(Scalar::Char)
        .map_err(|e| invalid(r, "char value", e))
}

fn read_interval(r: &mut Reader, tag: &str) -> Result<Scalar, Error> {
    if tag == "year_month" {
        let range = read_year_month(r)?;
        let months = number(r)?;
        return YearMonthValue::new(months, range)
            .map(Scalar::YearMonthInterval)
            .map_err(|e| invalid(r, "interval", e));
    }
    let range = read_day_time(r)?;
    let micros = number(r)?;
    DayTimeValue::new(micros, range)
        .map(Scalar::DayTimeInterval)
        .map_err(|e| invalid(r, "interval", e))
}

fn read_leaf(r: &mut Reader, tag: &str) -> Result<Scalar, Error> {
    let value = match tag {
        "null" => Scalar::Null(DataType::read(r)?),
        "byte" => Scalar::Byte(number(r)?),
        "short" => Scalar::Short(number(r)?),
        "int" => Scalar::Integer(number(r)?),
        "long" => Scalar::Long(number(r)?),
        "float" => Scalar::Float(read_float(r)?),
        "double" => Scalar::Double(f64::read(r)?),
        "decimal" => read_decimal(r)?,
        "string" => {
            let text = r.string()?;
            let collation = Collation::read(r)?;
            if collation.is_utf8_binary() {
                return Err(r.error("a UTF8_BINARY string is written bare"));
            }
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
                TimePrecision::new(number(r)?).map_err(|e| invalid(r, "precision", e))?;
            let nanos = number(r)?;
            Scalar::Time(TimeValue::new(nanos, precision).map_err(|e| invalid(r, "time", e))?)
        }
        "calendar_interval" => Scalar::CalendarInterval(CalendarIntervalValue {
            months: number(r)?,
            days: number(r)?,
            micros: number(r)?,
        }),
        "year_month" | "day_time" => read_interval(r, tag)?,
        other => return Err(r.error(&format!("unknown literal ({other}"))),
    };
    r.close()?;
    Ok(value)
}

enum Frame {
    Array {
        element: DataType,
        contains_null: bool,
        items: Vec<Scalar>,
    },
    Map {
        key: DataType,
        value: DataType,
        value_contains_null: bool,
        entries: Vec<(Scalar, Scalar)>,
        pending: Option<Scalar>,
    },
    Struct {
        fields: Vec<Field>,
        items: Vec<Scalar>,
    },
}

enum Start {
    Leaf(Scalar),
    Open(Frame),
}

fn open_nested(r: &mut Reader, tag: &str) -> Result<Frame, Error> {
    let data_type = DataType::read(r)?;
    let frame = match (tag, &data_type) {
        (
            "array",
            DataType::Array {
                element,
                contains_null,
            },
        ) => Frame::Array {
            element: element.as_ref().clone(),
            contains_null: *contains_null,
            items: Vec::new(),
        },
        (
            "map",
            DataType::Map {
                key,
                value,
                value_contains_null,
            },
        ) => Frame::Map {
            key: key.as_ref().clone(),
            value: value.as_ref().clone(),
            value_contains_null: *value_contains_null,
            entries: Vec::new(),
            pending: None,
        },
        ("struct", DataType::Struct(fields)) => Frame::Struct {
            fields: fields.clone(),
            items: Vec::new(),
        },
        (_, other) => return Err(r.error(&format!("literal ({tag} has type {other:?}"))),
    };
    r.expect(&Token::ListOpen)?;
    Ok(frame)
}

fn start(r: &mut Reader) -> Result<Start, Error> {
    match r.peek() {
        Some(Token::Str(_)) => return r.string().map(|s| Start::Leaf(Scalar::string(s))),
        Some(Token::Atom(_)) => return bool::read(r).map(|b| Start::Leaf(Scalar::Boolean(b))),
        Some(Token::Open | Token::Close | Token::ListOpen | Token::ListClose) | None => {}
    }
    let tag = r.open_any()?;
    match tag.as_str() {
        "array" | "map" | "struct" => open_nested(r, &tag).map(Start::Open),
        other => read_leaf(r, other).map(Start::Leaf),
    }
}

fn build(r: &mut Reader, frame: Frame) -> Result<Scalar, Error> {
    r.close()?;
    let built = match frame {
        Frame::Array {
            element,
            contains_null,
            items,
        } => ArrayValue::new(element, contains_null, items).map(Scalar::Array),
        Frame::Map {
            key,
            value,
            value_contains_null,
            entries,
            pending: _,
        } => MapValue::new(key, value, value_contains_null, entries).map(Scalar::Map),
        Frame::Struct { fields, items } => StructValue::new(fields, items).map(Scalar::Struct),
    };
    built.map_err(|e| invalid(r, "nested value", e))
}

fn attach(r: &mut Reader, parent: &mut Frame, value: Scalar) -> Result<(), Error> {
    match parent {
        Frame::Array { items, .. } | Frame::Struct { items, .. } => items.push(value),
        Frame::Map {
            entries, pending, ..
        } => match pending.take() {
            None => *pending = Some(value),
            Some(key) => {
                r.close()?;
                entries.push((key, value));
            }
        },
    }
    Ok(())
}

fn read_tree(r: &mut Reader, root: Frame) -> Result<Scalar, Error> {
    let mut frames = vec![root];
    loop {
        let entry_value = matches!(
            frames.last(),
            Some(Frame::Map {
                pending: Some(_),
                ..
            })
        );
        if !entry_value && r.list_end() {
            let frame = frames
                .pop()
                .ok_or_else(|| r.error("a value closes twice"))?;
            let value = build(r, frame)?;
            match frames.last_mut() {
                None => return Ok(value),
                Some(parent) => attach(r, parent, value)?,
            }
            continue;
        }
        if !entry_value && matches!(frames.last(), Some(Frame::Map { .. })) {
            r.open("entry")?;
        }
        match start(r)? {
            Start::Leaf(value) => {
                let parent = frames
                    .last_mut()
                    .ok_or_else(|| r.error("a value has no parent"))?;
                attach(r, parent, value)?;
            }
            Start::Open(frame) => {
                frames.push(frame);
                if frames.len() > MAX_NESTING {
                    return Err(invalid(r, "value", too_deep()));
                }
            }
        }
    }
}

fn floor(value: &Scalar) -> usize {
    let mut bytes = 0usize;
    let mut pending = vec![value];
    while let Some(node) = pending.pop() {
        bytes = bytes.saturating_add(TYPE_LEVEL_BYTES.saturating_mul(node.nesting()));
        if let Scalar::Array(array) = node {
            pending.extend(array.elements());
        } else if let Scalar::Struct(structure) = node {
            pending.extend(structure.values());
        } else if let Scalar::Map(map) = node {
            pending.extend(map.entries().iter().flat_map(|(k, v)| [k, v]));
        }
    }
    bytes
}

impl Text for Scalar {
    fn write(&self, w: &mut Writer) {
        w.reserve(floor(self));
        let mut steps = vec![Put::Value(self)];
        while let Some(step) = steps.pop() {
            if w.is_over() {
                return;
            }
            match step {
                Put::Value(value) => put(value, &mut steps, w),
                Put::Entry(key, value) => {
                    w.open("entry");
                    steps.extend([Put::Close, Put::Value(value), Put::Value(key)]);
                }
                Put::Close => w.close(),
            }
        }
    }

    fn read(r: &mut Reader) -> Result<Self, Error> {
        match start(r)? {
            Start::Leaf(value) => Ok(value),
            Start::Open(frame) => read_tree(r, frame),
        }
    }
}
