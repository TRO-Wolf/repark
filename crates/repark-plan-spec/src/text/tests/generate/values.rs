use super::{Gen, MAX_DEPTH};
use crate::written::{ExtensionType, WrittenField, WrittenType};
use repark_types::{
    ArrayValue, CalendarIntervalValue, CharLength, CharValue, Collation, DataType, DayTimeField,
    DayTimeRange, DayTimeValue, DecimalType, DecimalValue, Field, FieldId, GeographySrid,
    GeometrySrid, MapValue, Metadata, MetadataValue, Scalar, StructValue, TimePrecision, TimeValue,
    YearMonthField, YearMonthRange, YearMonthValue,
};

fn type_tag(value: &DataType) -> &'static str {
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

fn scalar_tag(value: &Scalar) -> &'static str {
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
    pub(super) fn metadata(&mut self) -> Metadata {
        let mut metadata = Metadata::new();
        for index in 0..self.below(3) {
            let value = match self.turn("value1", 7) {
                0 => MetadataValue::Null,
                1 => MetadataValue::Boolean(self.flip()),
                2 => MetadataValue::Long(self.int()),
                3 => MetadataValue::Double(-0.0),
                4 => MetadataValue::String(self.word()),
                5 => MetadataValue::Metadata(Metadata::new().with("k", MetadataValue::Long(1))),
                _ => MetadataValue::Array(vec![MetadataValue::String(self.word())]),
            };
            metadata = metadata.with(format!("key{index}"), value);
        }
        metadata
    }

    pub(crate) fn data_type(&mut self, depth: usize) -> DataType {
        let leaf = depth >= MAX_DEPTH;
        let choice = if leaf { self.below(22) } else { self.below(26) };
        let ym = [YearMonthField::Year, YearMonthField::Month];
        let dt = [
            DayTimeField::Day,
            DayTimeField::Hour,
            DayTimeField::Minute,
            DayTimeField::Second,
        ];
        let value = match choice {
            0 => DataType::Null,
            1 => DataType::Boolean,
            2 => DataType::Byte,
            3 => DataType::Short,
            4 => DataType::Integer,
            5 => DataType::Long,
            6 => DataType::Float,
            7 => DataType::Double,
            8 => {
                let precision = u32::try_from(1 + self.below(38)).unwrap_or(1);
                let scale = u32::try_from(self.below(usize::try_from(precision).unwrap_or(1) + 1))
                    .unwrap_or(0);
                DataType::Decimal(DecimalType::new(precision, scale).expect("decimal"))
            }
            9 => DataType::string(),
            10 => DataType::String(Collation::from_name("UTF8_LCASE").expect("collation")),
            11 => DataType::char(1 + self.next() % 300).expect("char"),
            12 => DataType::varchar(1 + self.next() % 300).expect("varchar"),
            13 => DataType::Binary,
            14 => DataType::Date,
            15 => DataType::Timestamp,
            16 => DataType::TimestampNtz,
            17 => DataType::Time(
                TimePrecision::new(u32::try_from(self.below(7)).unwrap_or(0)).expect("time"),
            ),
            18 => DataType::CalendarInterval,
            19 => {
                let (a, b) = (self.below(2), self.below(2));
                DataType::YearMonthInterval(
                    YearMonthRange::new(ym[a.min(b)], ym[a.max(b)]).expect("range"),
                )
            }
            20 => {
                let (a, b) = (self.below(4), self.below(4));
                DataType::DayTimeInterval(
                    DayTimeRange::new(dt[a.min(b)], dt[a.max(b)]).expect("range"),
                )
            }
            21 => match self.below(5) {
                0 => DataType::Variant,
                1 => DataType::Geometry(GeometrySrid::any()),
                2 => DataType::Geometry(GeometrySrid::code(4326).expect("srid")),
                3 => DataType::Geography(GeographySrid::any()),
                _ => DataType::Geography(GeographySrid::code(4326).expect("srid")),
            },
            22 | 23 => DataType::array(self.data_type(depth + 1), self.flip()),
            24 => DataType::map(
                self.data_type(depth + 1),
                self.data_type(depth + 1),
                self.flip(),
            ),
            _ => {
                let mut fields = Vec::new();
                for _ in 0..=self.below(2) {
                    let mut field = Field::new(self.word(), self.data_type(depth + 1), self.flip());
                    field = field
                        .with_metadata(self.metadata())
                        .expect("a string comment");
                    if self.field_ids && self.flip() {
                        field = field.with_id(FieldId::new(self.small()));
                    }
                    fields.push(field);
                }
                DataType::Struct(fields)
            }
        };
        self.mark("DataType", type_tag(&value));
        value
    }

    pub(crate) fn written(&mut self, depth: usize) -> WrittenType {
        let choice = if depth >= MAX_DEPTH {
            self.below(2)
        } else {
            self.below(5)
        };
        let value = match choice {
            0 => WrittenType::Spark(self.data_type(depth + 1)),
            1 => WrittenType::Extension(if self.flip() {
                ExtensionType::TimestampNs
            } else {
                ExtensionType::TimestampTzNs
            }),
            2 => WrittenType::array(self.written(depth + 1), self.flip()),
            3 => WrittenType::map(
                self.written(depth + 1),
                self.written(depth + 1),
                self.flip(),
            ),
            _ => {
                let fields = (0..=self.below(2))
                    .map(|_| WrittenField {
                        name: self.word(),
                        data_type: self.written(depth + 1),
                        nullable: self.flip(),
                        metadata: self.metadata(),
                    })
                    .collect();
                WrittenType::structure(fields).expect("a struct")
            }
        };
        let tag = match &value {
            WrittenType::Spark(_) => "Spark",
            WrittenType::Extension(_) => "Extension",
            WrittenType::Nested(_) => "Nested",
        };
        self.mark("WrittenType", tag);
        value
    }

    #[expect(
        clippy::too_many_lines,
        reason = "one arm per kind, so every kind is generated"
    )]
    pub(crate) fn scalar(&mut self, depth: usize) -> Scalar {
        let choice = self.below(if depth >= MAX_DEPTH { 19 } else { 22 });
        let value = match choice {
            0 => {
                self.field_ids = false;
                let data_type = self.data_type(depth + 1);
                self.field_ids = true;
                Scalar::Null(data_type)
            }
            1 => Scalar::Boolean(self.flip()),
            2 => Scalar::Byte(i8::try_from(self.small() % 100).unwrap_or(0)),
            3 => Scalar::Short(i16::try_from(self.small()).unwrap_or(0)),
            4 => Scalar::Integer(self.small()),
            5 => Scalar::Long(self.int()),
            6 => Scalar::Float(match self.below(4) {
                0 => f32::from_bits(0x7fc0_0001),
                1 => -0.0,
                2 => f32::INFINITY,
                _ => 1.1,
            }),
            7 => Scalar::Double(match self.below(5) {
                0 => f64::from_bits(0xfff8_0000_0000_0002),
                1 => -0.0,
                2 => f64::NEG_INFINITY,
                3 => 2e23,
                _ => 0.1,
            }),
            8 => {
                let precision = u32::try_from(1 + self.below(38)).unwrap_or(1);
                let scale = precision / 2;
                let decimal = DecimalType::new(precision, scale).expect("decimal");
                let unscaled = i128::from(self.small()) % 10_i128.pow(precision);
                Scalar::Decimal(DecimalValue::new(unscaled, decimal).expect("decimal value"))
            }
            9 => Scalar::string(self.word()),
            10 => Scalar::String(
                self.word(),
                Collation::from_name("UTF8_LCASE").expect("collation"),
            ),
            11 => {
                let length = CharLength::new(12).expect("length");
                let text = self.word();
                let value = if self.flip() {
                    CharValue::char(&text, length)
                } else {
                    CharValue::varchar(&text, length)
                };
                Scalar::Char(value.expect("char value"))
            }
            12 => Scalar::Binary(vec![0, 255, 16, 7]),
            13 => Scalar::Date(self.small()),
            14 => Scalar::Timestamp(self.int()),
            15 => Scalar::TimestampNtz(self.int()),
            16 => Scalar::Time(
                TimeValue::new(3_600_000_000_000, TimePrecision::new(3).expect("precision"))
                    .expect("time"),
            ),
            17 => Scalar::CalendarInterval(CalendarIntervalValue {
                months: self.small(),
                days: -3,
                micros: self.int(),
            }),
            18 => {
                if self.flip() {
                    let range = YearMonthRange::new(YearMonthField::Year, YearMonthField::Month)
                        .expect("range");
                    Scalar::YearMonthInterval(YearMonthValue::new(14, range).expect("interval"))
                } else {
                    let range =
                        DayTimeRange::new(DayTimeField::Hour, DayTimeField::Minute).expect("range");
                    Scalar::DayTimeInterval(
                        DayTimeValue::new(3 * 60_000_000, range).expect("interval"),
                    )
                }
            }
            19 => Scalar::Array(
                ArrayValue::new(
                    DataType::Integer,
                    true,
                    vec![Scalar::Integer(1), Scalar::Null(DataType::Integer)],
                )
                .expect("array"),
            ),
            20 => Scalar::Map(
                MapValue::new(
                    DataType::string(),
                    DataType::Long,
                    false,
                    vec![(Scalar::string("k"), Scalar::Long(2))],
                )
                .expect("map"),
            ),
            _ => Scalar::Struct(
                StructValue::new(
                    vec![Field::new("x", DataType::Integer, true)],
                    vec![Scalar::Integer(3)],
                )
                .expect("struct"),
            ),
        };
        self.mark("Scalar", scalar_tag(&value));
        value
    }
}
