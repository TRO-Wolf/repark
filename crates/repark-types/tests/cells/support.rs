use repark_types::{DataType, Field, Metadata, MetadataValue, ParseOptions, parse_data_type};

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
        Json::Str(atom) => parse_data_type(atom, ParseOptions::default())
            .unwrap_or_else(|e| panic!("atom {atom}: {e}")),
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

pub fn options_for(settings: &str) -> ParseOptions {
    let mut options = ParseOptions::default();
    if settings.contains("spark.sql.timestampType=TIMESTAMP_NTZ") {
        options.default_timestamp = repark_types::DefaultTimestamp::Ntz;
    }
    options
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
