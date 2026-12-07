use repark_types::{DataType, Field, MAX_NESTING, ParseOptions, parse_data_type};

type Error = String;

struct Cursor<'a> {
    text: &'a str,
    at: usize,
}

enum Frame {
    Element,
    Key,
    Value(DataType),
    Member { fields: Vec<Field>, name: String },
}

enum Step<'a> {
    Type(&'a DataType),
    Text(String),
}

impl<'a> Cursor<'a> {
    fn new(text: &'a str) -> Self {
        Self { text, at: 0 }
    }

    fn fail(&self, reason: &str) -> Error {
        format!("{reason} at offset {}", self.at)
    }

    fn rest(&self) -> &'a str {
        self.text.get(self.at..).unwrap_or_default()
    }

    fn eat(&mut self, token: &str) -> bool {
        if self.rest().starts_with(token) {
            self.at += token.len();
            true
        } else {
            false
        }
    }

    fn expect(&mut self, token: &str) -> Result<(), Error> {
        if self.eat(token) {
            Ok(())
        } else {
            Err(self.fail(&format!("expected `{token}`")))
        }
    }

    fn end(&self) -> Result<(), Error> {
        if self.rest().is_empty() {
            Ok(())
        } else {
            Err(self.fail("unexpected text"))
        }
    }

    fn flag(&mut self, yes: &str, no: &str) -> Result<bool, Error> {
        if self.eat(yes) {
            Ok(true)
        } else if self.eat(no) {
            Ok(false)
        } else {
            Err(self.fail(&format!("expected `{yes}` or `{no}`")))
        }
    }

    fn quoted(&mut self) -> Result<String, Error> {
        self.expect("`")?;
        let mut value = String::new();
        let mut chars = self.rest().char_indices();
        while let Some((offset, c)) = chars.next() {
            if c != '`' {
                value.push(c);
                continue;
            }
            if self
                .rest()
                .get(offset + 1..)
                .is_some_and(|r| r.starts_with('`'))
            {
                value.push('`');
                chars.next();
                continue;
            }
            self.at += offset + 1;
            return Ok(value);
        }
        Err(self.fail("an unclosed quoted name"))
    }

    fn atom(&mut self) -> Result<DataType, Error> {
        let rest = self.rest();
        let close = rest
            .find(']')
            .ok_or_else(|| self.fail("an unclosed type"))?;
        let sql = rest.get(..close).unwrap_or_default();
        if sql.is_empty() || sql.contains('<') {
            return Err(self.fail("expected a scalar type"));
        }
        let read = parse_data_type(sql, ParseOptions::default())
            .map_err(|error| self.fail(&error.message()))?;
        if nested(&read) || print_type(&read) != format!("[{sql}]") {
            return Err(self.fail("the scalar type is not in its printed form"));
        }
        self.at += close + 1;
        Ok(read)
    }

    fn data_type(&mut self) -> Result<DataType, Error> {
        let mut stack: Vec<Frame> = Vec::new();
        loop {
            let mut value = if self.eat("[") {
                self.atom()?
            } else if self.eat("array<") {
                stack.push(Frame::Element);
                check_depth(stack.len())?;
                continue;
            } else if self.eat("map<") {
                stack.push(Frame::Key);
                check_depth(stack.len())?;
                continue;
            } else if self.eat("struct<") {
                check_depth(stack.len() + 1)?;
                if self.eat(">") {
                    DataType::Struct(Vec::new())
                } else {
                    let name = self.quoted()?;
                    self.expect(":")?;
                    stack.push(Frame::Member {
                        fields: Vec::new(),
                        name,
                    });
                    continue;
                }
            } else {
                return Err(self.fail("expected a type"));
            };
            loop {
                match stack.pop() {
                    None => return Ok(value),
                    Some(Frame::Element) => {
                        self.expect(",")?;
                        let contains_null = self.flag("null", "notnull")?;
                        self.expect(">")?;
                        value = DataType::array(value, contains_null);
                    }
                    Some(Frame::Key) => {
                        self.expect(",")?;
                        stack.push(Frame::Value(value));
                        break;
                    }
                    Some(Frame::Value(key)) => {
                        self.expect(",")?;
                        let contains_null = self.flag("null", "notnull")?;
                        self.expect(">")?;
                        value = DataType::map(key, value, contains_null);
                    }
                    Some(Frame::Member { mut fields, name }) => {
                        self.expect(":")?;
                        let nullable = self.flag("null", "notnull")?;
                        fields.push(Field::new(name, value, nullable));
                        if self.eat(",") {
                            let name = self.quoted()?;
                            self.expect(":")?;
                            stack.push(Frame::Member { fields, name });
                            break;
                        }
                        self.expect(">")?;
                        value = DataType::Struct(fields);
                    }
                }
            }
        }
    }
}

fn check_depth(levels: usize) -> Result<(), Error> {
    if levels > MAX_NESTING {
        return Err(format!("nested past {MAX_NESTING}"));
    }
    Ok(())
}

fn nested(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Array { .. } | DataType::Map { .. } | DataType::Struct(_)
    )
}

fn flag(value: bool) -> &'static str {
    if value { "null" } else { "notnull" }
}

pub fn parse_type(text: &str) -> Result<DataType, Error> {
    let mut cursor = Cursor::new(text);
    let data_type = cursor.data_type()?;
    cursor.end()?;
    Ok(data_type)
}

pub fn print_type(data_type: &DataType) -> String {
    let mut out = String::new();
    let mut steps = vec![Step::Type(data_type)];
    while let Some(step) = steps.pop() {
        match step {
            Step::Text(text) => out.push_str(&text),
            Step::Type(DataType::Array {
                element,
                contains_null,
            }) => {
                out.push_str("array<");
                steps.push(Step::Text(format!(",{}>", flag(*contains_null))));
                steps.push(Step::Type(element));
            }
            Step::Type(DataType::Map {
                key,
                value,
                value_contains_null,
            }) => {
                out.push_str("map<");
                steps.push(Step::Text(format!(",{}>", flag(*value_contains_null))));
                steps.push(Step::Type(value));
                steps.push(Step::Text(",".to_string()));
                steps.push(Step::Type(key));
            }
            Step::Type(DataType::Struct(fields)) => {
                out.push_str("struct<");
                steps.push(Step::Text(">".to_string()));
                for (index, field) in fields.iter().enumerate().rev() {
                    steps.push(Step::Text(format!(":{}", flag(field.nullable()))));
                    steps.push(Step::Type(field.data_type()));
                    let comma = if index == 0 { "" } else { "," };
                    steps.push(Step::Text(format!(
                        "{comma}`{}`:",
                        field.name().replace('`', "``")
                    )));
                }
            }
            Step::Type(scalar) => {
                out.push('[');
                out.push_str(&scalar.sql());
                out.push(']');
            }
        }
    }
    out
}
