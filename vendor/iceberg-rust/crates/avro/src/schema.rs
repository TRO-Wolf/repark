// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::collections::HashMap;

use repark_iceberg_error::{Error, ErrorKind, Result};
use serde_json::{Map, Value};

use crate::decode::{Decoder, invalid};
use crate::name::{ICEBERG_FIELD_NAME_PROP, is_apache_avro_name, uniquified_avro_names};

const FIELD_ID_PROP: &str = "field-id";
const MAX_DEPTH: usize = 128;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NodeId(usize);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Logical {
    None,
    Date,
    TimeMillis,
    TimeMicros,
    TimestampMillis,
    TimestampMicros,
    TimestampNanos,
    LocalTimestamp,
    Decimal,
    Uuid,
    Other,
}

impl Logical {
    fn named(name: &str) -> Self {
        match name {
            "date" => Self::Date,
            "time-millis" => Self::TimeMillis,
            "time-micros" => Self::TimeMicros,
            "timestamp-millis" => Self::TimestampMillis,
            "timestamp-micros" => Self::TimestampMicros,
            "timestamp-nanos" => Self::TimestampNanos,
            "local-timestamp-millis" | "local-timestamp-micros" | "local-timestamp-nanos" => {
                Self::LocalTimestamp
            }
            "decimal" => Self::Decimal,
            "uuid" => Self::Uuid,
            "big-decimal" | "duration" => Self::Other,
            _ => Self::None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecordField {
    pub name: String,
    pub field_id: Option<i32>,
    pub node: NodeId,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Node {
    Null,
    Boolean,
    Int(Logical),
    Long(Logical),
    Float,
    Double,
    Bytes(Logical),
    String(Logical),
    Fixed(usize, Logical),
    Enum(usize),
    Array(NodeId),
    Map(NodeId),
    Union(Vec<NodeId>),
    Record(Vec<RecordField>),
}

impl Node {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Null => "null",
            Self::Boolean => "boolean",
            Self::Int(_) => "int",
            Self::Long(_) => "long",
            Self::Float => "float",
            Self::Double => "double",
            Self::Bytes(_) => "bytes",
            Self::String(_) => "string",
            Self::Fixed(..) => "fixed",
            Self::Enum(_) => "enum",
            Self::Array(_) => "array",
            Self::Map(_) => "map",
            Self::Union(_) => "union",
            Self::Record(_) => "record",
        }
    }
}

#[derive(Clone, Debug)]
pub struct WriterSchema {
    nodes: Vec<Node>,
    root: NodeId,
}

impl WriterSchema {
    pub fn parse(text: &[u8]) -> Result<Self> {
        let json: Value = serde_json::from_slice(text).map_err(|error| {
            Error::new(ErrorKind::DataInvalid, "The Avro schema is not valid JSON")
                .with_source(error)
        })?;
        let mut parser = Parser::default();
        let root = parser.parse(&json, "")?;
        Ok(Self {
            nodes: parser.nodes,
            root,
        })
    }

    pub fn root(&self) -> NodeId {
        self.root
    }

    pub fn node(&self, id: NodeId) -> &Node {
        &self.nodes[id.0]
    }

    pub fn skip(&self, id: NodeId, decoder: &mut Decoder<'_>) -> Result<()> {
        self.skip_nested(id, decoder, 0)
    }

    fn skip_nested(&self, id: NodeId, decoder: &mut Decoder<'_>, depth: usize) -> Result<()> {
        if depth > MAX_DEPTH {
            return Err(invalid("Avro value is nested too deeply"));
        }
        match self.node(id) {
            Node::Null => Ok(()),
            Node::Boolean => decoder.boolean().map(drop),
            Node::Int(_) => decoder.int().map(drop),
            Node::Enum(symbols) => {
                let index = decoder.int()?;
                match usize::try_from(index) {
                    Ok(index) if index < *symbols => Ok(()),
                    _ => Err(invalid(format!(
                        "Avro enum has {symbols} symbols, but a value uses symbol {index}"
                    ))),
                }
            }
            Node::Long(_) => decoder.long().map(drop),
            Node::Float => decoder.float().map(drop),
            Node::Double => decoder.double().map(drop),
            Node::Bytes(_) | Node::String(_) => decoder.bytes().map(drop),
            Node::Fixed(size, _) => decoder.fixed(*size).map(drop),
            Node::Array(item) => skip_items(decoder, |decoder| {
                self.skip_nested(*item, decoder, depth + 1)
            }),
            Node::Map(value) => skip_items(decoder, |decoder| {
                decoder.bytes()?;
                self.skip_nested(*value, decoder, depth + 1)
            }),
            Node::Union(branches) => {
                let branch = union_branch(branches, decoder.long()?)?;
                self.skip_nested(*branch, decoder, depth + 1)
            }
            Node::Record(fields) => fields
                .iter()
                .try_for_each(|field| self.skip_nested(field.node, decoder, depth + 1)),
        }
    }
}

fn skip_items<'a>(
    decoder: &mut Decoder<'a>,
    mut skip: impl FnMut(&mut Decoder<'a>) -> Result<()>,
) -> Result<()> {
    loop {
        let count = decoder.item_count()?;
        if count == 0 {
            return Ok(());
        }
        for _ in 0..count {
            let before = decoder.remaining();
            skip(decoder)?;
            if decoder.remaining() == before {
                break;
            }
        }
    }
}

pub(crate) fn union_branch<T>(branches: &[T], index: i64) -> Result<&T> {
    usize::try_from(index)
        .ok()
        .and_then(|index| branches.get(index))
        .ok_or_else(|| {
            invalid(format!(
                "Avro union has {} branches, but a value uses branch {index}",
                branches.len()
            ))
        })
}

#[derive(Default)]
struct Parser {
    nodes: Vec<Node>,
    named: HashMap<String, NodeId>,
}

impl Parser {
    fn add(&mut self, node: Node) -> NodeId {
        self.nodes.push(node);
        NodeId(self.nodes.len() - 1)
    }

    fn parse(&mut self, json: &Value, namespace: &str) -> Result<NodeId> {
        match json {
            Value::String(name) => self.parse_name(name, namespace, Logical::None),
            Value::Object(object) => self.parse_object(object, namespace),
            Value::Array(branches) => {
                let branches = branches
                    .iter()
                    .map(|branch| self.parse(branch, namespace))
                    .collect::<Result<Vec<_>>>()?;
                Ok(self.add(Node::Union(branches)))
            }
            _ => Err(invalid(format!("Not an Avro type: {json}"))),
        }
    }

    fn parse_name(&mut self, name: &str, namespace: &str, logical: Logical) -> Result<NodeId> {
        let node = match name {
            "null" => Node::Null,
            "boolean" => Node::Boolean,
            "int" => Node::Int(logical),
            "long" => Node::Long(logical),
            "float" => Node::Float,
            "double" => Node::Double,
            "bytes" => Node::Bytes(logical),
            "string" => Node::String(logical),
            _ => {
                return self
                    .named
                    .get(&full_name(name, namespace))
                    .copied()
                    .ok_or_else(|| invalid(format!("The Avro schema does not define '{name}'")));
            }
        };
        Ok(self.add(node))
    }

    fn parse_object(&mut self, object: &Map<String, Value>, namespace: &str) -> Result<NodeId> {
        let logical = object
            .get("logicalType")
            .and_then(Value::as_str)
            .map_or(Logical::None, Logical::named);
        match object.get("type") {
            Some(Value::String(name)) => match name.as_str() {
                "record" => self.parse_record(object, namespace),
                "array" => {
                    let item = self.parse(required(object, "items")?, namespace)?;
                    Ok(self.add(Node::Array(item)))
                }
                "map" => {
                    let value = self.parse(required(object, "values")?, namespace)?;
                    Ok(self.add(Node::Map(value)))
                }
                "enum" => {
                    let symbols = required(object, "symbols")?
                        .as_array()
                        .ok_or_else(|| invalid("An Avro enum has no list of symbols"))?
                        .len();
                    self.define(object, namespace, Node::Enum(symbols))
                }
                "fixed" => {
                    let size = required(object, "size")?
                        .as_u64()
                        .and_then(|size| usize::try_from(size).ok())
                        .ok_or_else(|| invalid("An Avro fixed has no valid size"))?;
                    self.define(object, namespace, Node::Fixed(size, logical))
                }
                name => self.parse_name(name, namespace, logical),
            },
            Some(inner) => {
                let id = self.parse(inner, namespace)?;
                Ok(self.annotate(id, logical))
            }
            None => Err(invalid("An Avro type has no 'type' attribute")),
        }
    }

    fn annotate(&mut self, id: NodeId, outer: Logical) -> NodeId {
        let node = match &self.nodes[id.0] {
            _ if outer == Logical::None => return id,
            Node::Int(Logical::None) => Node::Int(outer),
            Node::Long(Logical::None) => Node::Long(outer),
            Node::Bytes(Logical::None) => Node::Bytes(outer),
            Node::String(Logical::None) => Node::String(outer),
            Node::Fixed(size, Logical::None) => Node::Fixed(*size, outer),
            _ => return id,
        };
        self.add(node)
    }

    fn define(
        &mut self,
        object: &Map<String, Value>,
        namespace: &str,
        node: Node,
    ) -> Result<NodeId> {
        let name = defined_name(object, namespace)?;
        let id = self.add(node);
        self.named.insert(name, id);
        Ok(id)
    }

    fn parse_record(&mut self, object: &Map<String, Value>, namespace: &str) -> Result<NodeId> {
        let name = defined_name(object, namespace)?;
        let id = self.add(Node::Record(Vec::new()));
        let namespace = name.rsplit_once('.').map_or("", |(namespace, _)| namespace);
        let fields = required(object, "fields")?
            .as_array()
            .ok_or_else(|| invalid(format!("Avro record '{name}' has no list of fields")))?;
        self.named.insert(name.clone(), id);
        let mut names = Vec::with_capacity(fields.len());
        let mut parsed = Vec::with_capacity(fields.len());
        for field in fields.iter().filter_map(Value::as_object) {
            let written = text(field, "name")
                .ok_or_else(|| invalid(format!("A field of Avro record '{name}' has no name")))?;
            let original = text(field, ICEBERG_FIELD_NAME_PROP).unwrap_or(written);
            names.push((written.to_string(), original.to_string()));
            parsed.push(RecordField {
                name: written.to_string(),
                field_id: field
                    .get(FIELD_ID_PROP)
                    .and_then(Value::as_i64)
                    .and_then(|field_id| i32::try_from(field_id).ok()),
                node: self.parse_object(field, namespace)?,
            });
        }
        if names
            .iter()
            .any(|(written, original)| written != original || !is_apache_avro_name(written))
        {
            for (field, name) in parsed.iter_mut().zip(uniquified_avro_names(&names)) {
                field.name = name;
            }
        }
        for (position, field) in parsed.iter().enumerate() {
            if parsed[..position]
                .iter()
                .any(|other| other.name == field.name)
            {
                return Err(invalid(format!(
                    "Avro record '{name}' has two fields named '{}'",
                    field.name
                )));
            }
        }
        self.nodes[id.0] = Node::Record(parsed);
        Ok(id)
    }
}

fn required<'a>(object: &'a Map<String, Value>, key: &str) -> Result<&'a Value> {
    object
        .get(key)
        .ok_or_else(|| invalid(format!("An Avro type has no '{key}' attribute")))
}

fn text<'a>(object: &'a Map<String, Value>, key: &str) -> Option<&'a str> {
    object.get(key).and_then(Value::as_str)
}

fn full_name(name: &str, namespace: &str) -> String {
    if namespace.is_empty() || name.contains('.') {
        name.to_string()
    } else {
        format!("{namespace}.{name}")
    }
}

fn defined_name(object: &Map<String, Value>, namespace: &str) -> Result<String> {
    let name = text(object, "name").ok_or_else(|| invalid("A named Avro type has no name"))?;
    Ok(full_name(
        name,
        text(object, "namespace").unwrap_or(namespace),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::encode::{put_bytes, put_long};

    fn schema(text: &str) -> WriterSchema {
        WriterSchema::parse(text.as_bytes()).unwrap()
    }

    fn fields(schema: &WriterSchema, id: NodeId) -> &[RecordField] {
        match schema.node(id) {
            Node::Record(fields) => fields,
            other => panic!("expected a record, got {}", other.kind()),
        }
    }

    #[test]
    fn names_ids_and_references_are_resolved() {
        let schema = schema(
            r#"{"type":"record","name":"outer","namespace":"a.b","fields":[
                {"name":"x","type":["null",{"type":"fixed","name":"f","size":3}],"default":null,"field-id":7},
                {"name":"y","type":"f"},
                {"name":"z","type":"a.b.f","field-id":"no"},
                {"name":"d","type":{"type":"int","logicalType":"date"}},
                {"name":"e","type":{"type":{"type":"long"},"logicalType":"timestamp-micros"}},
                {"name":"g","type":"long","logicalType":"time-micros"}]}"#,
        );
        let fields = fields(&schema, schema.root());
        assert_eq!(fields[0].field_id, Some(7));
        assert_eq!(fields[2].field_id, None);
        assert_eq!(fields[1].node, fields[2].node);
        assert_eq!(schema.node(fields[1].node), &Node::Fixed(3, Logical::None));
        assert_eq!(schema.node(fields[3].node), &Node::Int(Logical::Date));
        assert_eq!(
            schema.node(fields[4].node),
            &Node::Long(Logical::TimestampMicros)
        );
        assert_eq!(
            schema.node(fields[5].node),
            &Node::Long(Logical::TimeMicros)
        );
    }

    #[test]
    fn broken_schemas_are_refused() {
        for text in [
            "",
            "{",
            "7",
            r#""nothing""#,
            r#"{"type":"array"}"#,
            r#"{"type":"map"}"#,
            r#"{"type":"enum","name":"e"}"#,
            r#"{"type":"fixed","name":"f","size":-1}"#,
            r#"{"type":"fixed","size":1}"#,
            r#"{"name":"x"}"#,
            r#"{"type":"record","name":"r"}"#,
            r#"{"type":"record","name":"r","fields":7}"#,
            r#"{"type":"record","name":"r","fields":[{"type":"int"}]}"#,
            r#"{"type":"record","name":"r","fields":[{"name":"a","type":"int"},{"name":"a","type":"int"}]}"#,
        ] {
            let error = WriterSchema::parse(text.as_bytes()).err().unwrap();
            assert_eq!(error.kind(), ErrorKind::DataInvalid, "{text}");
        }
    }

    #[test]
    fn every_type_is_skipped_to_its_end() {
        let schema = schema(
            r#"{"type":"record","name":"r","fields":[
                {"name":"a","type":"null"},{"name":"b","type":"boolean"},{"name":"c","type":"int"},
                {"name":"d","type":"long"},{"name":"e","type":"float"},{"name":"f","type":"double"},
                {"name":"g","type":"bytes"},{"name":"h","type":"string"},
                {"name":"i","type":{"type":"fixed","name":"i4","size":4}},
                {"name":"j","type":{"type":"enum","name":"en","symbols":["x","y"]}},
                {"name":"k","type":{"type":"array","items":"long"}},
                {"name":"l","type":{"type":"map","values":"int"}},
                {"name":"m","type":["null","string"]},
                {"name":"n","type":{"type":"array","items":"null"}}]}"#,
        );
        let mut out = vec![1];
        put_long(&mut out, -3);
        put_long(&mut out, i64::MIN);
        out.extend_from_slice(&[0; 12]);
        put_bytes(&mut out, b"bytes");
        put_bytes(&mut out, b"text");
        out.extend_from_slice(&[9; 4]);
        put_long(&mut out, 1);
        put_long(&mut out, -2);
        put_long(&mut out, 2);
        put_long(&mut out, 300);
        put_long(&mut out, 5);
        put_long(&mut out, 0);
        put_long(&mut out, 1);
        put_bytes(&mut out, b"key");
        put_long(&mut out, 1);
        put_long(&mut out, 0);
        put_long(&mut out, 1);
        put_bytes(&mut out, b"branch");
        put_long(&mut out, i64::MAX);
        put_long(&mut out, 0);
        out.push(0xaa);
        let mut decoder = Decoder::new(&out);
        schema.skip(schema.root(), &mut decoder).unwrap();
        assert_eq!(decoder.remaining(), 1);
        for end in 0..out.len() - 1 {
            let mut decoder = Decoder::new(&out[..end]);
            assert!(schema.skip(schema.root(), &mut decoder).is_err(), "{end}");
        }
    }

    #[test]
    fn recursive_types_end_in_an_error_and_not_in_a_crash() {
        let list = schema(
            r#"{"type":"record","name":"r","fields":[{"name":"next","type":["null","r"]}]}"#,
        );
        assert!(
            list.skip(list.root(), &mut Decoder::new(&[2, 2, 2, 0]))
                .is_ok()
        );
        let deep = vec![2; 1_000_000];
        let endless = schema(r#"{"type":"record","name":"r","fields":[{"name":"r","type":"r"}]}"#);
        for (schema, bytes) in [(&list, deep.as_slice()), (&endless, &[])] {
            let error = schema
                .skip(schema.root(), &mut Decoder::new(bytes))
                .err()
                .unwrap();
            assert_eq!(error.kind(), ErrorKind::DataInvalid);
        }
    }

    #[test]
    fn unions_and_enums_check_their_index() {
        let union = schema(r#"["null","int"]"#);
        let symbols = schema(r#"{"type":"enum","name":"e","symbols":["x"]}"#);
        for schema in [&union, &symbols] {
            for index in [-1, 2, i64::MAX] {
                let mut out = Vec::new();
                put_long(&mut out, index);
                assert!(schema.skip(schema.root(), &mut Decoder::new(&out)).is_err());
            }
        }
    }
}
