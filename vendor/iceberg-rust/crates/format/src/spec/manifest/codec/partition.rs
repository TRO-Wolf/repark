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

use std::collections::HashSet;

use ordered_float::OrderedFloat;
use repark_avro::decode::Decoder;
use repark_avro::encode::{put_bytes, put_long};
use repark_avro::name::{ICEBERG_FIELD_NAME_PROP, java_avro_name, uniquified_avro_names};
use repark_avro::schema::{Logical, Node, NodeId, RecordField, WriterSchema};
use repark_avro::source::{Binary, Fit, Integer, Slot, Wanted, match_fields};
use repark_iceberg_error::Result;
use serde_json::Value as JsonValue;
use uuid::Uuid;

use super::invalid;
use crate::spec::values::decimal_utils::i128_from_be_bytes;
use crate::spec::{
    Literal, NestedField, PrimitiveLiteral, PrimitiveType, Struct, StructType, Type,
};

#[derive(Clone, Copy, Debug)]
enum Source {
    Boolean,
    Int,
    Long(Integer),
    Float,
    FloatFromInteger(Integer),
    Double,
    DoubleFromFloat,
    DoubleFromInteger(Integer),
    String(Binary),
    Uuid(Binary),
    Fixed(Binary, usize),
    Binary(Binary),
    Decimal(Binary, usize),
}

impl Source {
    fn fit(node: &Node, wanted: &Type) -> Fit<Self> {
        use Logical as L;
        use Node as N;
        use PrimitiveType as P;
        let mismatch = || {
            Err(format!(
                "Avro {} cannot be read as a partition value of type {wanted}",
                node.kind()
            ))
        };
        let Type::Primitive(wanted) = wanted else {
            return mismatch();
        };
        let long = |unit: Logical| match node {
            N::Int(L::None) => Some(Self::Long(Integer::Int)),
            N::Long(logical) if *logical == L::None || *logical == unit => {
                Some(Self::Long(Integer::Long))
            }
            _ => None,
        };
        let source = match (wanted, node) {
            (P::Boolean, N::Boolean) => Some(Self::Boolean),
            (P::Int, N::Int(L::None) | N::Long(L::None)) => Some(Self::Int),
            (P::Date, N::Int(L::None | L::Date)) => Some(Self::Int),
            (P::Long, _) => long(L::None),
            (P::Time, _) => long(L::TimeMicros),
            (P::Timestamp | P::Timestamptz, _) => long(L::TimestampMicros),
            (P::TimestampNs | P::TimestamptzNs, _) => long(L::TimestampNanos),
            (P::Float, N::Float) => Some(Self::Float),
            (P::Float, N::Int(L::None)) => Some(Self::FloatFromInteger(Integer::Int)),
            (P::Float, N::Long(L::None)) => Some(Self::FloatFromInteger(Integer::Long)),
            (P::Double, N::Double) => Some(Self::Double),
            (P::Double, N::Float) => Some(Self::DoubleFromFloat),
            (P::Double, N::Int(L::None)) => Some(Self::DoubleFromInteger(Integer::Int)),
            (P::Double, N::Long(L::None)) => Some(Self::DoubleFromInteger(Integer::Long)),
            (P::Uuid, N::String(L::None | L::Uuid)) => Some(Self::Uuid(Binary::Sized)),
            (P::Uuid, N::Fixed(16, L::None | L::Uuid)) => Some(Self::Uuid(Binary::Fixed(16))),
            (P::Decimal { precision, .. }, N::Bytes(L::None | L::Decimal)) => {
                decimal_size(*precision).map(|size| Self::Decimal(Binary::Sized, size))
            }
            (P::Decimal { precision, .. }, N::Fixed(written, L::None | L::Decimal)) => {
                decimal_size(*precision).map(|size| Self::Decimal(Binary::Fixed(*written), size))
            }
            (P::String, _) => Binary::fit_text(node).ok().map(Self::String),
            (P::Fixed(size), _) => Binary::fit_text(node)
                .ok()
                .zip(usize::try_from(*size).ok())
                .map(|(source, size)| Self::Fixed(source, size)),
            (P::Binary, _) => Binary::fit(node).ok().map(Self::Binary),
            _ => None,
        };
        source.map_or_else(mismatch, Ok)
    }

    fn read(&self, decoder: &mut Decoder<'_>) -> Result<Literal> {
        let float = |value| PrimitiveLiteral::Float(OrderedFloat(value));
        let double = |value| PrimitiveLiteral::Double(OrderedFloat(value));
        let value = match self {
            Self::Boolean => PrimitiveLiteral::Boolean(decoder.boolean()?),
            Self::Int => PrimitiveLiteral::Int(decoder.int()?),
            Self::Long(source) => PrimitiveLiteral::Long(source.read(decoder)?),
            Self::Float => float(decoder.float()?),
            Self::FloatFromInteger(source) => float(source.read(decoder)? as f32),
            Self::Double => double(decoder.double()?),
            Self::DoubleFromFloat => double(f64::from(decoder.float()?)),
            Self::DoubleFromInteger(source) => double(source.read(decoder)? as f64),
            Self::String(source) => {
                PrimitiveLiteral::String(source.read_text(decoder)?.to_string())
            }
            Self::Uuid(source) => PrimitiveLiteral::UInt128(read_uuid(source.read(decoder)?)?),
            Self::Fixed(source, size) => {
                let bytes = source.read(decoder)?;
                if bytes.len() != *size {
                    return Err(invalid(format!(
                        "A partition value of type fixed[{size}] has {} bytes",
                        bytes.len()
                    )));
                }
                PrimitiveLiteral::Binary(bytes.to_vec())
            }
            Self::Binary(source) => PrimitiveLiteral::Binary(source.read(decoder)?.to_vec()),
            Self::Decimal(source, size) => {
                let bytes = source.read(decoder)?;
                let value = (bytes.len() == *size).then(|| i128_from_be_bytes(bytes));
                PrimitiveLiteral::Int128(value.flatten().ok_or_else(|| {
                    invalid(format!(
                        "A decimal partition value has {} bytes instead of {size}",
                        bytes.len()
                    ))
                })?)
            }
        };
        Ok(Literal::Primitive(value))
    }
}

fn decimal_size(precision: u32) -> Option<usize> {
    usize::try_from(Type::decimal_required_bytes(precision).ok()?).ok()
}

fn read_uuid(bytes: &[u8]) -> Result<u128> {
    if let Ok(raw) = <[u8; 16]>::try_from(bytes) {
        return Ok(u128::from_be_bytes(raw));
    }
    let uuid = Uuid::try_parse_ascii(bytes)?;
    Ok(uuid.as_u128())
}

#[derive(Clone, Debug)]
enum Step {
    Skip(NodeId),
    Read {
        position: usize,
        required: bool,
        slot: Slot<Source>,
    },
}

#[derive(Clone, Debug)]
pub(super) struct PartitionPlan {
    width: usize,
    steps: Vec<Step>,
}

impl PartitionPlan {
    pub(super) fn fit(
        schema: &WriterSchema,
        written: &[RecordField],
        wanted: &StructType,
    ) -> Fit<Self> {
        let names: Vec<(String, String)> = wanted
            .fields()
            .iter()
            .map(|field| (java_avro_name(&field.name).into_owned(), field.name.clone()))
            .collect();
        let names = uniquified_avro_names(&names);
        let names: Vec<[&str; 1]> = names.iter().map(|name| [name.as_str()]).collect();
        let known: Vec<Wanted<'_>> = wanted
            .fields()
            .iter()
            .zip(&names)
            .map(|(field, names)| Wanted {
                names,
                field_id: Some(field.id),
            })
            .collect();
        let matched = match_fields(written, &known);
        for (position, field) in wanted.fields().iter().enumerate() {
            if field.required && !matched.contains(&Some(position)) {
                return Err(format!("Partition field '{}' is missing", field.name));
            }
        }
        let steps = written
            .iter()
            .zip(matched)
            .map(|(field, position)| {
                let wanted =
                    position.and_then(|position| Some((position, wanted.fields().get(position)?)));
                match wanted {
                    None => Step::Skip(field.node),
                    Some((position, wanted)) => Step::Read {
                        position,
                        required: wanted.required,
                        slot: Slot::build(schema, field.node, |node| {
                            Source::fit(node, &wanted.field_type)
                        }),
                    },
                }
            })
            .collect();
        Ok(Self {
            width: known.len(),
            steps,
        })
    }

    pub(super) fn read(&self, schema: &WriterSchema, decoder: &mut Decoder<'_>) -> Result<Struct> {
        let mut values = vec![None; self.width];
        for step in &self.steps {
            match step {
                Step::Skip(node) => schema.skip(*node, decoder)?,
                Step::Read {
                    position,
                    required,
                    slot,
                } => {
                    let value = slot.read(decoder, Source::read)?;
                    if *required && value.is_none() {
                        return Err(invalid("A required partition value is null"));
                    }
                    if let Some(place) = values.get_mut(*position) {
                        *place = value;
                    }
                }
            }
        }
        Ok(Struct::from_iter(values))
    }
}

pub(super) struct PartitionWriter<'a> {
    fields: Vec<&'a NestedField>,
    repeated_fixed: Option<u64>,
}

impl<'a> PartitionWriter<'a> {
    pub(super) fn new(partition_type: &'a StructType) -> Self {
        let mut sizes = HashSet::new();
        let repeated_fixed = partition_type
            .fields()
            .iter()
            .filter_map(|field| match field.field_type.as_ref() {
                Type::Primitive(PrimitiveType::Fixed(size)) => Some(*size),
                _ => None,
            })
            .find(|size| !sizes.insert(*size));
        Self {
            fields: partition_type.fields().iter().map(AsRef::as_ref).collect(),
            repeated_fixed,
        }
    }

    pub(super) fn schema_text(&self) -> Result<String> {
        let mut names: Vec<(String, &str)> = Vec::with_capacity(self.fields.len());
        let mut fields = Vec::with_capacity(self.fields.len());
        for field in &self.fields {
            let name = java_avro_name(&field.name);
            if let Some((_, other)) = names.iter().find(|(known, _)| *known == name) {
                return Err(invalid(format!(
                    "Iceberg fields '{other}' and '{}' both produce Avro field name '{name}'",
                    field.name
                )));
            }
            let kind = type_text(&field.field_type)?;
            let kind = if field.required {
                kind
            } else {
                format!(r#"["null",{kind}],"default":null"#)
            };
            let original = if name == field.name {
                String::new()
            } else {
                let original = JsonValue::from(field.name.as_str());
                format!(r#","{ICEBERG_FIELD_NAME_PROP}":{original}"#)
            };
            fields.push(format!(
                r#"{{"name":{},"type":{kind},"field-id":{}{original}}}"#,
                JsonValue::from(name.as_ref()),
                field.id
            ));
            names.push((name.into_owned(), &field.name));
        }
        Ok(fields.join(","))
    }

    pub(super) fn field_ids(&self) -> impl Iterator<Item = i32> {
        self.fields.iter().map(|field| field.id)
    }

    pub(super) fn put(&self, out: &mut Vec<u8>, partition: &Struct) -> Result<()> {
        if let Some(size) = self.repeated_fixed {
            return Err(invalid(format!(
                "Two partition fields have the type fixed[{size}], which a manifest can define only once"
            )));
        }
        for (position, field) in self.fields.iter().enumerate() {
            match partition.fields().get(position).and_then(Option::as_ref) {
                None if field.required => {
                    return Err(invalid(format!(
                        "Partition field '{}' is required, but its value is null",
                        field.name
                    )));
                }
                None => put_long(out, 0),
                Some(value) => {
                    if !field.required {
                        put_long(out, 1);
                    }
                    put_value(out, field, value)?;
                }
            }
        }
        Ok(())
    }
}

fn type_text(kind: &Type) -> Result<String> {
    let unsupported = || invalid(format!("A partition field cannot have the type {kind}"));
    let Type::Primitive(kind) = kind else {
        return Err(unsupported());
    };
    let text = match kind {
        PrimitiveType::Boolean => r#""boolean""#,
        PrimitiveType::Int => r#""int""#,
        PrimitiveType::Long => r#""long""#,
        PrimitiveType::Float => r#""float""#,
        PrimitiveType::Double => r#""double""#,
        PrimitiveType::String => r#""string""#,
        PrimitiveType::Binary => r#""bytes""#,
        PrimitiveType::Date => r#"{"type":"int","logicalType":"date"}"#,
        PrimitiveType::Time => r#"{"type":"long","logicalType":"time-micros"}"#,
        PrimitiveType::Timestamp | PrimitiveType::Timestamptz => {
            r#"{"type":"long","logicalType":"timestamp-micros"}"#
        }
        PrimitiveType::TimestampNs | PrimitiveType::TimestamptzNs => {
            r#"{"type":"long","logicalType":"timestamp-nanos"}"#
        }
        PrimitiveType::Uuid => r#"{"type":"string","logicalType":"uuid"}"#,
        PrimitiveType::Fixed(size) => {
            return Ok(format!(
                r#"{{"type":"fixed","name":"fixed_{size}","size":{size}}}"#
            ));
        }
        PrimitiveType::Decimal { precision, scale } => {
            let size = Type::decimal_required_bytes(*precision)?;
            return Ok(format!(
                r#"{{"type":"fixed","name":"decimal_{precision}_{scale}","size":{size},"logicalType":"decimal","scale":{scale},"precision":{precision}}}"#
            ));
        }
        PrimitiveType::Unknown => return Err(unsupported()),
    };
    Ok(text.to_string())
}

fn put_value(out: &mut Vec<u8>, field: &NestedField, value: &Literal) -> Result<()> {
    use PrimitiveLiteral as V;
    use PrimitiveType as P;
    let mismatch = || {
        invalid(format!(
            "Partition field '{}' has the type {}, but its value is {value:?}",
            field.name, field.field_type
        ))
    };
    let (Type::Primitive(kind), Literal::Primitive(value)) = (field.field_type.as_ref(), value)
    else {
        return Err(mismatch());
    };
    match (kind, value) {
        (P::Boolean, V::Boolean(value)) => out.push(u8::from(*value)),
        (P::Int | P::Date | P::Long, V::Int(value)) => put_long(out, i64::from(*value)),
        (
            P::Long | P::Time | P::Timestamp | P::Timestamptz | P::TimestampNs | P::TimestamptzNs,
            V::Long(value),
        ) => put_long(out, *value),
        (P::Float, V::Float(value)) => out.extend_from_slice(&value.to_le_bytes()),
        (P::Double, V::Float(value)) => {
            out.extend_from_slice(&f64::from(value.0).to_le_bytes());
        }
        (P::Double, V::Double(value)) => out.extend_from_slice(&value.to_le_bytes()),
        (P::String, V::String(value)) => put_bytes(out, value.as_bytes()),
        (P::Binary, V::Binary(value)) => put_bytes(out, value),
        (P::Uuid, V::UInt128(value)) => {
            put_bytes(out, Uuid::from_u128(*value).to_string().as_bytes());
        }
        (P::Fixed(size), V::Binary(value)) if u64::try_from(value.len()).ok() == Some(*size) => {
            out.extend_from_slice(value);
        }
        (P::Decimal { precision, .. }, V::Int128(value)) => {
            let size = usize::try_from(Type::decimal_required_bytes(*precision)?)?;
            let bytes = value.to_be_bytes();
            let (extension, bytes) = bytes
                .split_at_checked(bytes.len() - size)
                .ok_or_else(mismatch)?;
            let sign = if *value < 0 { 0xff } else { 0 };
            let negative = bytes.first().is_some_and(|byte| *byte >= 0x80);
            if extension.iter().any(|byte| *byte != sign) || negative != (*value < 0) {
                return Err(mismatch());
            }
            out.extend_from_slice(bytes);
        }
        _ => return Err(mismatch()),
    }
    Ok(())
}

pub(super) fn repeated_id(ids: impl Iterator<Item = i32>) -> Option<i32> {
    let mut known = HashSet::new();
    ids.into_iter().find(|id| !known.insert(*id))
}
