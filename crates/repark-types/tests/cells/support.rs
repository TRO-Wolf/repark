use repark_types::{
    CharLength, Collation, DataType, DayTimeField, DayTimeRange, DecimalType, Field,
    GEOGRAPHY_SRIDS, GEOMETRY_SRIDS, GeographySrid, GeometrySrid, Metadata, MetadataValue,
    TimePrecision, YearMonthField, YearMonthRange,
};

#[derive(Debug, Clone, PartialEq)]
pub enum Json {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(String),
    Array(Vec<Json>),
    Object(Vec<(String, Json)>),
}

impl Json {
    pub fn get(&self, key: &str) -> Option<&Json> {
        match self {
            Json::Object(entries) => entries.iter().find(|(k, _)| k == key).map(|(_, v)| v),
            _ => None,
        }
    }
}

struct JsonReader<'a> {
    chars: std::iter::Peekable<std::str::Chars<'a>>,
}

impl JsonReader<'_> {
    fn skip(&mut self) {
        while self.chars.peek().is_some_and(|c| c.is_whitespace()) {
            self.chars.next();
        }
    }

    fn value(&mut self) -> Json {
        self.skip();
        match self.chars.peek().copied() {
            Some('{') => {
                self.chars.next();
                let mut entries = Vec::new();
                loop {
                    self.skip();
                    if self.chars.peek() == Some(&'}') {
                        self.chars.next();
                        return Json::Object(entries);
                    }
                    let Json::Str(key) = self.value() else {
                        panic!("object key")
                    };
                    self.skip();
                    assert_eq!(self.chars.next(), Some(':'));
                    let value = self.value();
                    entries.push((key, value));
                    self.skip();
                    if self.chars.peek() == Some(&',') {
                        self.chars.next();
                    }
                }
            }
            Some('[') => {
                self.chars.next();
                let mut items = Vec::new();
                loop {
                    self.skip();
                    if self.chars.peek() == Some(&']') {
                        self.chars.next();
                        return Json::Array(items);
                    }
                    items.push(self.value());
                    self.skip();
                    if self.chars.peek() == Some(&',') {
                        self.chars.next();
                    }
                }
            }
            Some('"') => {
                self.chars.next();
                let mut out = String::new();
                loop {
                    match self.chars.next().expect("unterminated string") {
                        '"' => return Json::Str(out),
                        '\\' => match self.chars.next().expect("escape") {
                            'n' => out.push('\n'),
                            't' => out.push('\t'),
                            'r' => out.push('\r'),
                            'b' => out.push('\u{8}'),
                            'f' => out.push('\u{c}'),
                            'u' => {
                                let hex: String =
                                    (0..4).map(|_| self.chars.next().expect("hex")).collect();
                                let code = u32::from_str_radix(&hex, 16).expect("hex");
                                out.push(char::from_u32(code).unwrap_or('\u{fffd}'));
                            }
                            other => out.push(other),
                        },
                        other => out.push(other),
                    }
                }
            }
            Some('t') => {
                self.word("true");
                Json::Bool(true)
            }
            Some('f') => {
                self.word("false");
                Json::Bool(false)
            }
            Some('n') => {
                self.word("null");
                Json::Null
            }
            _ => {
                let mut text = String::new();
                while self
                    .chars
                    .peek()
                    .is_some_and(|c| c.is_ascii_digit() || "+-.eE".contains(*c))
                {
                    text.push(self.chars.next().expect("digit"));
                }
                if text.contains(['.', 'e', 'E']) {
                    Json::Float(text.parse().expect("float"))
                } else {
                    Json::Int(text.parse().expect("int"))
                }
            }
        }
    }

    fn word(&mut self, word: &str) {
        for expected in word.chars() {
            assert_eq!(self.chars.next(), Some(expected));
        }
    }
}

pub fn parse_json(text: &str) -> Json {
    JsonReader {
        chars: text.chars().peekable(),
    }
    .value()
}

fn metadata_value(json: &Json) -> MetadataValue {
    match json {
        Json::Null => MetadataValue::Null,
        Json::Bool(b) => MetadataValue::Boolean(*b),
        Json::Int(i) => MetadataValue::Long(*i),
        Json::Float(f) => MetadataValue::Double(*f),
        Json::Str(s) => MetadataValue::String(s.clone()),
        Json::Array(items) => MetadataValue::Array(items.iter().map(metadata_value).collect()),
        Json::Object(_) => MetadataValue::Metadata(metadata(json)),
    }
}

pub fn metadata(json: &Json) -> Metadata {
    let Json::Object(entries) = json else {
        panic!("metadata object")
    };
    entries.iter().fold(Metadata::new(), |m, (k, v)| {
        m.with(k.clone(), metadata_value(v))
    })
}

pub fn data_type(json: &Json) -> DataType {
    match json {
        Json::Str(text) => atom(text),
        Json::Object(_) => {
            if let Some(element) = json.get("a") {
                let Some(Json::Bool(n)) = json.get("n") else {
                    panic!("n")
                };
                return DataType::array(data_type(element), *n);
            }
            if let Some(key) = json.get("k") {
                let Some(Json::Bool(n)) = json.get("n") else {
                    panic!("n")
                };
                return DataType::map(data_type(key), data_type(json.get("v").expect("v")), *n);
            }
            let Some(Json::Array(fields)) = json.get("s") else {
                panic!("s")
            };
            DataType::Struct(fields.iter().map(field).collect())
        }
        other => panic!("unexpected {other:?}"),
    }
}

fn field(json: &Json) -> Field {
    let Some(Json::Str(name)) = json.get("name") else {
        panic!("name")
    };
    let Some(Json::Bool(nullable)) = json.get("null") else {
        panic!("null")
    };
    Field::new(
        name.clone(),
        data_type(json.get("t").expect("t")),
        *nullable,
    )
    .with_metadata(metadata(json.get("meta").expect("meta")))
    .expect("a string comment")
}

pub fn unescape(cell: &str) -> Option<String> {
    if cell == "\\N" {
        return None;
    }
    let mut out = String::new();
    let mut chars = cell.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('t') => out.push('\t'),
            Some('n') => out.push('\n'),
            Some('r') => out.push('\r'),
            Some(other) => out.push(other),
            None => out.push('\\'),
        }
    }
    Some(out)
}

pub struct Table {
    pub header: Vec<String>,
    pub rows: Vec<Vec<Option<String>>>,
}

impl Table {
    pub fn parse(text: &str) -> Table {
        let mut lines = text.lines();
        let header: Vec<String> = lines
            .next()
            .expect("header")
            .split('\t')
            .map(str::to_string)
            .collect();
        let rows = lines
            .filter(|l| !l.is_empty())
            .map(|l| {
                let row: Vec<Option<String>> = l.split('\t').map(unescape).collect();
                assert_eq!(row.len(), header.len(), "row {l}");
                row
            })
            .collect();
        Table { header, rows }
    }

    pub fn col(&self, name: &str) -> usize {
        self.header
            .iter()
            .position(|h| h == name)
            .unwrap_or_else(|| panic!("column {name}"))
    }

    pub fn cell<'a>(&self, row: &'a [Option<String>], name: &str) -> &'a str {
        row[self.col(name)].as_deref().unwrap_or("\\N")
    }
}

fn leaves() -> Vec<DataType> {
    let mut out = vec![
        DataType::Null,
        DataType::Boolean,
        DataType::Byte,
        DataType::Short,
        DataType::Integer,
        DataType::Long,
        DataType::Float,
        DataType::Double,
        DataType::String(Collation::utf8_binary()),
        DataType::Binary,
        DataType::Date,
        DataType::Timestamp,
        DataType::TimestampNtz,
        DataType::CalendarInterval,
        DataType::Variant,
    ];
    for precision in 0..=38 {
        for scale in 0..=precision {
            out.extend(
                DecimalType::new(precision, scale)
                    .ok()
                    .map(DataType::Decimal),
            );
        }
    }
    for length in [0, 1, 2, 3, 4, 5, 10, 255, 256, 65_535, 2_147_483_647] {
        if let Ok(length) = CharLength::new(length) {
            out.push(DataType::Char(length));
            out.push(DataType::Varchar(length));
        }
    }
    for precision in 0..=6 {
        out.extend(TimePrecision::new(precision).ok().map(DataType::Time));
    }
    let months = [YearMonthField::Year, YearMonthField::Month];
    let days = [
        DayTimeField::Day,
        DayTimeField::Hour,
        DayTimeField::Minute,
        DayTimeField::Second,
    ];
    for start in months {
        for end in months {
            out.extend(
                YearMonthRange::new(start, end)
                    .ok()
                    .map(DataType::YearMonthInterval),
            );
        }
    }
    for start in days {
        for end in days {
            out.extend(
                DayTimeRange::new(start, end)
                    .ok()
                    .map(DataType::DayTimeInterval),
            );
        }
    }
    out.push(DataType::Geometry(GeometrySrid::any()));
    out.extend(
        GEOMETRY_SRIDS
            .iter()
            .filter_map(|code| GeometrySrid::code(i64::from(*code)).ok())
            .map(DataType::Geometry),
    );
    out.push(DataType::Geography(GeographySrid::any()));
    out.extend(
        GEOGRAPHY_SRIDS
            .iter()
            .filter_map(|code| GeographySrid::code(i64::from(*code)).ok())
            .map(DataType::Geography),
    );
    out
}

fn top_level(text: &str) -> Vec<&str> {
    let mut parts = Vec::new();
    let (mut depth, mut from) = (0usize, 0usize);
    for (at, character) in text.char_indices() {
        match character {
            '<' => depth += 1,
            '>' => depth -= 1,
            ',' if depth == 0 => {
                parts.push(text[from..at].trim());
                from = at + 1;
            }
            _ => {}
        }
    }
    parts.push(text[from..].trim());
    parts
}

fn nested(text: &str) -> Option<DataType> {
    if let Some(inner) = text
        .strip_prefix("ARRAY<")
        .and_then(|t| t.strip_suffix('>'))
    {
        return Some(DataType::array(atom(inner), true));
    }
    if let Some(inner) = text.strip_prefix("MAP<").and_then(|t| t.strip_suffix('>')) {
        let parts = top_level(inner);
        return Some(DataType::map(atom(parts[0]), atom(parts[1]), true));
    }
    let inner = text.strip_prefix("STRUCT<")?.strip_suffix('>')?;
    let fields = top_level(inner)
        .into_iter()
        .filter(|part| !part.is_empty())
        .map(|part| {
            let (name, rest) = part.split_once(": ").expect("a field");
            let (shown, nullable) = match rest.strip_suffix(" NOT NULL") {
                Some(shown) => (shown, false),
                None => (rest, true),
            };
            Field::new(name.trim_matches('`'), atom(shown), nullable)
        })
        .collect();
    Some(DataType::Struct(fields))
}

pub fn atom(text: &str) -> DataType {
    if let Some(built) = nested(text) {
        return built;
    }
    if let Some(name) = text.strip_prefix("STRING COLLATE ") {
        return DataType::String(
            Collation::from_name(name).unwrap_or_else(|e| panic!("atom {text}: {e}")),
        );
    }
    leaves()
        .into_iter()
        .find(|leaf| leaf.sql().eq_ignore_ascii_case(text))
        .unwrap_or_else(|| panic!("atom {text} is no printed leaf type"))
}

pub fn report(name: &str, total: usize, failures: &[String]) {
    eprintln!(
        "{name}: {} of {total} cells agree with Spark",
        total - failures.len()
    );
    for failure in failures.iter().take(25) {
        eprintln!("  {failure}");
    }
    assert!(
        failures.is_empty(),
        "{name}: {} of {total} cells differ from Spark",
        failures.len()
    );
}
