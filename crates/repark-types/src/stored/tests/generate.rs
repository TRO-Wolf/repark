use std::collections::BTreeSet;

use crate::collate::Collation;
use crate::columns::{COMMENT_KEY, Field, FieldId, Metadata, MetadataValue};
use crate::literal::{
    ArrayValue, CalendarIntervalValue, CharValue, DayTimeValue, DecimalValue, MapValue, Scalar,
    StructValue, TimeValue, YearMonthValue,
};
use crate::logical::{
    CharLength, DataType, DayTimeField, DayTimeRange, DecimalType, GeographySrid, GeometrySrid,
    TimePrecision, YearMonthField, YearMonthRange,
};

pub(super) const MAX_DEPTH: usize = 4;

const WORDS: [&str; 9] = [
    "a",
    "Col_1",
    "with space",
    "quote\"d",
    "tab\tand\nline",
    "Zürich",
    "",
    "back\\slash",
    "ctl\u{1}",
];

const COLLATIONS: [&str; 5] = [
    "UTF8_LCASE",
    "UNICODE",
    "UNICODE_CI",
    "UTF8_BINARY_RTRIM",
    "EN_CI_AI",
];

pub(super) struct Gen {
    state: u64,
    turn: usize,
    pub(super) types: BTreeSet<&'static str>,
    pub(super) values: BTreeSet<&'static str>,
    pub(super) ranges: BTreeSet<String>,
}

fn ym_ranges() -> Vec<YearMonthRange> {
    let fields = [YearMonthField::Year, YearMonthField::Month];
    let mut out = Vec::new();
    for (index, start) in fields.iter().enumerate() {
        for end in &fields[index..] {
            out.push(YearMonthRange::new(*start, *end).expect("range"));
        }
    }
    out
}

fn dt_ranges() -> Vec<DayTimeRange> {
    let fields = [
        DayTimeField::Day,
        DayTimeField::Hour,
        DayTimeField::Minute,
        DayTimeField::Second,
    ];
    let mut out = Vec::new();
    for (index, start) in fields.iter().enumerate() {
        for end in &fields[index..] {
            out.push(DayTimeRange::new(*start, *end).expect("range"));
        }
    }
    out
}

pub(super) fn type_tag(value: &DataType) -> &'static str {
    match value {
        DataType::Null => "Null",
        DataType::Boolean => "Boolean",
        DataType::Byte => "Byte",
        DataType::Short => "Short",
        DataType::Integer => "Integer",
        DataType::Long => "Long",
        DataType::Float => "Float",
        DataType::Double => "Double",
        DataType::Decimal(_) => "Decimal",
        DataType::String(_) => "String",
        DataType::Char(_) => "Char",
        DataType::Varchar(_) => "Varchar",
        DataType::Binary => "Binary",
        DataType::Date => "Date",
        DataType::Timestamp => "Timestamp",
        DataType::TimestampNtz => "TimestampNtz",
        DataType::TimestampNs => "TimestampNs",
        DataType::TimestampTzNs => "TimestampTzNs",
        DataType::Time(_) => "Time",
        DataType::CalendarInterval => "CalendarInterval",
        DataType::YearMonthInterval(_) => "YearMonthInterval",
        DataType::DayTimeInterval(_) => "DayTimeInterval",
        DataType::Array { .. } => "Array",
        DataType::Map { .. } => "Map",
        DataType::Struct(_) => "Struct",
        DataType::Variant => "Variant",
        DataType::Geometry(_) => "Geometry",
        DataType::Geography(_) => "Geography",
    }
}

pub(super) fn value_tag(value: &Scalar) -> &'static str {
    match value {
        Scalar::Null(_) => "Null",
        Scalar::Boolean(_) => "Boolean",
        Scalar::Byte(_) => "Byte",
        Scalar::Short(_) => "Short",
        Scalar::Integer(_) => "Integer",
        Scalar::Long(_) => "Long",
        Scalar::Float(_) => "Float",
        Scalar::Double(_) => "Double",
        Scalar::Decimal(_) => "Decimal",
        Scalar::String(..) => "String",
        Scalar::Char(_) => "Char",
        Scalar::Binary(_) => "Binary",
        Scalar::Date(_) => "Date",
        Scalar::Timestamp(_) => "Timestamp",
        Scalar::TimestampNtz(_) => "TimestampNtz",
        Scalar::Time(_) => "Time",
        Scalar::CalendarInterval(_) => "CalendarInterval",
        Scalar::YearMonthInterval(_) => "YearMonthInterval",
        Scalar::DayTimeInterval(_) => "DayTimeInterval",
        Scalar::Array(_) => "Array",
        Scalar::Map(_) => "Map",
        Scalar::Struct(_) => "Struct",
    }
}

impl Gen {
    pub(super) fn new(seed: u64) -> Self {
        Self {
            state: seed,
            turn: 0,
            types: BTreeSet::new(),
            values: BTreeSet::new(),
            ranges: BTreeSet::new(),
        }
    }

    fn next(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    pub(super) fn below(&mut self, n: usize) -> usize {
        usize::try_from(self.next() % u64::try_from(n.max(1)).expect("n")).expect("index")
    }

    fn offset(&mut self, n: usize) -> i64 {
        i64::try_from(self.below(n)).expect("offset")
    }

    fn flip(&mut self) -> bool {
        self.next() & 1 == 1
    }

    fn word(&mut self) -> String {
        WORDS[self.below(WORDS.len())].to_string()
    }

    fn long(&mut self) -> i64 {
        match self.below(5) {
            0 => i64::MIN,
            1 => i64::MAX,
            2 => -7,
            3 => 0,
            _ => i64::try_from(self.next() % 1_000_000).expect("small"),
        }
    }

    fn collation(&mut self) -> Collation {
        Collation::from_name(COLLATIONS[self.below(COLLATIONS.len())]).expect("collation")
    }

    fn ym_range(&mut self) -> YearMonthRange {
        self.turn += 1;
        let ranges = ym_ranges();
        let range = ranges[self.turn % ranges.len()];
        self.ranges.insert(format!(
            "ym {}-{}",
            range.start().word(),
            range.end().word()
        ));
        range
    }

    fn dt_range(&mut self) -> DayTimeRange {
        self.turn += 1;
        let ranges = dt_ranges();
        let range = ranges[self.turn % ranges.len()];
        self.ranges.insert(format!(
            "dt {}-{}",
            range.start().word(),
            range.end().word()
        ));
        range
    }

    fn meta_value(&mut self, depth: usize) -> MetadataValue {
        let leaf = depth >= 2;
        match self.below(if leaf { 5 } else { 7 }) {
            0 => MetadataValue::Null,
            1 => MetadataValue::Boolean(self.flip()),
            2 => MetadataValue::Long(self.long()),
            3 => MetadataValue::Double(
                [
                    -0.0,
                    f64::INFINITY,
                    0.1,
                    f64::from_bits(0x7ff8_0000_0000_0009),
                ][self.below(4)],
            ),
            4 => MetadataValue::String(self.word()),
            5 => MetadataValue::Metadata(self.metadata(depth + 1)),
            _ => MetadataValue::Array(
                (0..self.below(3))
                    .map(|_| self.meta_value(depth + 1))
                    .collect(),
            ),
        }
    }

    pub(super) fn metadata(&mut self, depth: usize) -> Metadata {
        let mut metadata = Metadata::new();
        for index in 0..self.below(3) {
            metadata = metadata.with(format!("key{index}"), self.meta_value(depth));
        }
        if depth == 0 && self.below(3) == 0 {
            metadata = metadata.with(COMMENT_KEY, MetadataValue::String(self.word()));
        }
        metadata
    }

    pub(super) fn field(&mut self, data_type: DataType) -> Field {
        let mut field = Field::new(self.word(), data_type, self.flip());
        field = field
            .with_metadata(self.metadata(0))
            .expect("a string comment");
        if self.flip() {
            field = field.with_id(FieldId::new(
                i32::try_from(self.below(2000)).expect("id") - 5,
            ));
        }
        field
    }

    fn leaf_type(&mut self) -> DataType {
        match self.below(22) {
            0 => DataType::Null,
            1 => DataType::Boolean,
            2 => DataType::Byte,
            3 => DataType::Short,
            4 => DataType::Integer,
            5 => DataType::Long,
            6 => DataType::Float,
            7 => DataType::Double,
            8 => {
                let precision = u32::try_from(1 + self.below(38)).expect("precision");
                let scale = u32::try_from(self.below(usize::try_from(precision).expect("p") + 1))
                    .expect("scale");
                DataType::Decimal(DecimalType::new(precision, scale).expect("decimal"))
            }
            9 => DataType::string(),
            10 => DataType::String(self.collation()),
            11 => DataType::char(1 + self.next() % 300).expect("char"),
            12 => DataType::varchar(1 + self.next() % 300).expect("varchar"),
            13 => DataType::Binary,
            14 => DataType::Date,
            15 => DataType::Timestamp,
            16 => DataType::TimestampNtz,
            17 => DataType::Time(
                TimePrecision::new(u32::try_from(self.below(7)).expect("p")).expect("time"),
            ),
            18 => DataType::CalendarInterval,
            19 => DataType::YearMonthInterval(self.ym_range()),
            20 => DataType::DayTimeInterval(self.dt_range()),
            _ => match self.below(7) {
                0 => DataType::Variant,
                1 => DataType::Geometry(GeometrySrid::any()),
                2 => DataType::Geometry(GeometrySrid::code(0).expect("srid")),
                3 => DataType::Geometry(GeometrySrid::code(3857).expect("srid")),
                4 => DataType::Geometry(GeometrySrid::code(4326).expect("srid")),
                5 => DataType::Geography(GeographySrid::any()),
                _ => DataType::Geography(GeographySrid::code(4326).expect("srid")),
            },
        }
    }

    pub(super) fn data_type(&mut self, depth: usize) -> DataType {
        let choice = self.below(if depth >= MAX_DEPTH { 4 } else { 7 });
        let value = match choice {
            4 => DataType::array(self.data_type(depth + 1), self.flip()),
            5 => DataType::map(
                self.data_type(depth + 1),
                self.data_type(depth + 1),
                self.flip(),
            ),
            6 => {
                let fields = (0..self.below(4))
                    .map(|_| {
                        let inner = self.data_type(depth + 1);
                        self.field(inner)
                    })
                    .collect();
                DataType::Struct(fields)
            }
            _ => self.leaf_type(),
        };
        self.types.insert(type_tag(&value));
        value
    }

    fn time(&mut self) -> Scalar {
        let precision = u32::try_from(self.below(7)).expect("p");
        let step = 10_i64.pow(9 - precision);
        let nanos = i64::try_from(self.next() % 86_400_000_000_000).expect("nanos") / step * step;
        let precision = TimePrecision::new(precision).expect("precision");
        Scalar::Time(TimeValue::new(nanos, precision).expect("time"))
    }

    fn interval(&mut self) -> Scalar {
        if self.flip() {
            let range = self.ym_range();
            let months = i32::try_from(self.below(500)).expect("m") - 250;
            let months = if range.end() == YearMonthField::Year {
                months * 12
            } else {
                months
            };
            return Scalar::YearMonthInterval(YearMonthValue::new(months, range).expect("ym"));
        }
        let range = self.dt_range();
        let unit = range.end().micros();
        let micros = (i64::try_from(self.below(100_000)).expect("n") - 50_000) * unit;
        Scalar::DayTimeInterval(DayTimeValue::new(micros, range).expect("dt"))
    }

    fn leaf_value(&mut self, depth: usize) -> Scalar {
        match self.below(20) {
            0 => Scalar::Null(self.data_type(depth + 1)),
            1 => Scalar::Boolean(self.flip()),
            2 => Scalar::Byte(i8::try_from(self.offset(256) - 128).expect("byte")),
            3 => Scalar::Short(i16::try_from(self.offset(65_536) - 32_768).expect("short")),
            4 => Scalar::Integer(i32::try_from(self.long() % 2_000_000_000).expect("int")),
            5 => Scalar::Long(self.long()),
            6 => Scalar::Float(
                [
                    f32::from_bits(0x7fc0_0001),
                    f32::from_bits(0x7f80_0001),
                    f32::from_bits(0xff80_0003),
                    -0.0,
                    f32::INFINITY,
                    1.1,
                    f32::MIN_POSITIVE,
                ][self.below(7)],
            ),
            7 => Scalar::Double(
                [
                    f64::from_bits(0xfff8_0000_0000_0002),
                    f64::from_bits(0x7ff0_0000_0000_0001),
                    f64::from_bits(0xfff0_0000_0000_0005),
                    -0.0,
                    f64::NEG_INFINITY,
                    2e23,
                    0.1,
                ][self.below(7)],
            ),
            8 => {
                let precision = u32::try_from(1 + self.below(38)).expect("p");
                let decimal = DecimalType::new(precision, precision / 2).expect("decimal");
                let unscaled = i128::from(self.long()) % 10_i128.pow(precision);
                Scalar::Decimal(DecimalValue::new(unscaled, decimal).expect("decimal value"))
            }
            9 => Scalar::string(self.word()),
            10 => Scalar::String(self.word(), self.collation()),
            11 => {
                let length = CharLength::new(12 + self.next() % 20).expect("length");
                let text = self.word();
                let value = if self.flip() {
                    CharValue::char(&text, length)
                } else {
                    CharValue::varchar(&text, length)
                };
                Scalar::Char(value.expect("char value"))
            }
            12 => Scalar::Binary(
                (0..self.below(6))
                    .map(|_| u8::try_from(self.next() & 255).expect("byte"))
                    .collect(),
            ),
            13 => Scalar::Date(i32::try_from(self.long() % 3_000_000).expect("date")),
            14 => Scalar::Timestamp(self.long()),
            15 => Scalar::TimestampNtz(self.long()),
            16 => self.time(),
            17 => Scalar::CalendarInterval(CalendarIntervalValue {
                months: i32::try_from(self.below(100)).expect("m") - 50,
                days: -3,
                micros: self.long(),
            }),
            _ => self.interval(),
        }
    }

    fn array(&mut self, depth: usize) -> Scalar {
        let seed = self.scalar(depth + 1);
        let element = seed.data_type();
        let contains_null = seed.is_null() || self.flip();
        let mut items = vec![seed];
        if contains_null {
            items.push(Scalar::Null(element.clone()));
        }
        if self.flip() {
            items.clear();
        }
        Scalar::Array(ArrayValue::new(element, contains_null, items).expect("array"))
    }

    fn map(&mut self, depth: usize) -> Scalar {
        let mut key = self.scalar(depth + 1);
        while key.is_null() {
            key = self.scalar(depth + 1);
        }
        let value = self.scalar(depth + 1);
        let refused = key
            .data_type()
            .distinct_parts()
            .into_iter()
            .any(|part| matches!(part, DataType::Map { .. } | DataType::Variant));
        let entries = if self.below(4) == 0 || refused {
            Vec::new()
        } else {
            vec![(key.clone(), value.clone())]
        };
        let nulls = value.is_null() || self.flip();
        let map = MapValue::new(key.data_type(), value.data_type(), nulls, entries);
        Scalar::Map(map.expect("map"))
    }

    fn structure(&mut self, depth: usize) -> Scalar {
        let values: Vec<Scalar> = (0..self.below(4)).map(|_| self.scalar(depth + 1)).collect();
        let fields = values
            .iter()
            .map(|value| {
                let field = self.field(value.data_type());
                let nullable = field.nullable() || value.is_null();
                let plain =
                    Field::new(field.name(), value.data_type(), nullable).with_metadata_of(&field);
                match field.id() {
                    Some(id) => plain.with_id(id),
                    None => plain,
                }
            })
            .collect();
        Scalar::Struct(StructValue::new(fields, values).expect("struct"))
    }

    pub(super) fn scalar(&mut self, depth: usize) -> Scalar {
        let choice = self.below(if depth >= MAX_DEPTH { 5 } else { 8 });
        let value = match choice {
            5 => self.array(depth),
            6 => self.map(depth),
            7 => self.structure(depth),
            _ => self.leaf_value(depth),
        };
        self.values.insert(value_tag(&value));
        value
    }
}
