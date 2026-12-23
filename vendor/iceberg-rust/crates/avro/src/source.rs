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

use repark_iceberg_error::Result;

use crate::decode::{Decoder, invalid, utf8};
use crate::schema::{Logical, Node, NodeId, RecordField, WriterSchema, union_branch};

const MAX_RESERVED: usize = 4_096;

pub type Fit<S> = std::result::Result<S, String>;

#[derive(Clone, Debug)]
enum Branch<S> {
    Null,
    Value(S),
    Unfit(String),
}

#[derive(Clone, Debug)]
enum Shape<S> {
    Plain(Branch<S>),
    Nullable { null: i64, value: S },
    Union(Vec<Branch<S>>),
}

#[derive(Clone, Debug)]
pub struct Slot<S>(Shape<S>);

impl<S> Slot<S> {
    pub fn build(
        schema: &WriterSchema,
        node: NodeId,
        mut fit: impl FnMut(&Node) -> Fit<S>,
    ) -> Self {
        let mut branch = |node: &Node| match node {
            Node::Null => Branch::Null,
            node => match fit(node) {
                Ok(source) => Branch::Value(source),
                Err(reason) => Branch::Unfit(reason),
            },
        };
        let Node::Union(nodes) = schema.node(node) else {
            return Self(Shape::Plain(branch(schema.node(node))));
        };
        let mut branches: Vec<Branch<S>> = nodes
            .iter()
            .map(|node| branch(schema.node(*node)))
            .collect();
        if let [Branch::Null, Branch::Value(_)] | [Branch::Value(_), Branch::Null] =
            branches.as_slice()
        {
            let null = i64::from(matches!(branches[1], Branch::Null));
            branches.retain(|branch| matches!(branch, Branch::Value(_)));
            if let Some(Branch::Value(value)) = branches.pop() {
                return Self(Shape::Nullable { null, value });
            }
        }
        Self(Shape::Union(branches))
    }

    #[inline]
    pub fn read<'a, T>(
        &self,
        decoder: &mut Decoder<'a>,
        read: impl FnOnce(&S, &mut Decoder<'a>) -> Result<T>,
    ) -> Result<Option<T>> {
        let branch = match &self.0 {
            Shape::Nullable { null, value } => {
                let index = decoder.long()?;
                return if index == *null {
                    Ok(None)
                } else if index == 1 - *null {
                    read(value, decoder).map(Some)
                } else {
                    union_branch(&[(), ()], index).map(|_| None)
                };
            }
            Shape::Plain(branch) => branch,
            Shape::Union(branches) => union_branch(branches, decoder.long()?)?,
        };
        match branch {
            Branch::Null => Ok(None),
            Branch::Value(source) => read(source, decoder).map(Some),
            Branch::Unfit(reason) => Err(invalid(reason.as_str())),
        }
    }
}

fn unfit<S>(wanted: &str, node: &Node) -> Fit<S> {
    Err(format!("Avro {} cannot be read as {wanted}", node.kind()))
}

#[derive(Clone, Copy, Debug)]
pub enum Integer {
    Int,
    Long,
}

impl Integer {
    pub fn fit(node: &Node) -> Fit<Self> {
        match node {
            Node::Int(Logical::None) => Ok(Self::Int),
            Node::Long(Logical::None) => Ok(Self::Long),
            node => unfit("an integer", node),
        }
    }

    #[inline]
    pub fn read(&self, decoder: &mut Decoder<'_>) -> Result<i64> {
        match self {
            Self::Int => decoder.int().map(i64::from),
            Self::Long => decoder.long(),
        }
    }

    #[inline]
    pub fn read_int(&self, decoder: &mut Decoder<'_>) -> Result<i32> {
        decoder.int()
    }
}

#[derive(Clone, Copy, Debug)]
pub enum Binary {
    Sized,
    Fixed(usize),
}

impl Binary {
    pub fn fit(node: &Node) -> Fit<Self> {
        match node {
            Node::Bytes(Logical::None) | Node::String(Logical::None) => Ok(Self::Sized),
            node => unfit("bytes", node),
        }
    }

    pub fn fit_text(node: &Node) -> Fit<Self> {
        match node {
            Node::Fixed(size, Logical::None) => Ok(Self::Fixed(*size)),
            node => Self::fit(node).or_else(|_| unfit("text", node)),
        }
    }

    #[inline]
    pub fn read<'a>(&self, decoder: &mut Decoder<'a>) -> Result<&'a [u8]> {
        match self {
            Self::Sized => decoder.bytes(),
            Self::Fixed(size) => decoder.fixed(*size),
        }
    }

    pub fn read_text<'a>(&self, decoder: &mut Decoder<'a>) -> Result<&'a str> {
        utf8(self.read(decoder)?)
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Flag;

impl Flag {
    pub fn fit(node: &Node) -> Fit<Self> {
        match node {
            Node::Boolean => Ok(Self),
            node => unfit("a boolean", node),
        }
    }

    pub fn read(&self, decoder: &mut Decoder<'_>) -> Result<bool> {
        decoder.boolean()
    }
}

#[derive(Clone, Debug)]
pub struct List<S> {
    item: Slot<S>,
}

impl<S> List<S> {
    pub fn fit(schema: &WriterSchema, node: &Node, fit: impl FnMut(&Node) -> Fit<S>) -> Fit<Self> {
        match node {
            Node::Array(item) => Ok(Self {
                item: Slot::build(schema, *item, fit),
            }),
            node => unfit("a list", node),
        }
    }

    #[inline]
    pub fn read<'a, C>(
        &self,
        decoder: &mut Decoder<'a>,
        with_capacity: impl FnOnce(usize) -> C,
        mut add: impl FnMut(&mut C, &S, &mut Decoder<'a>) -> Result<()>,
    ) -> Result<C> {
        let mut count = decoder.item_count()?;
        let mut items = with_capacity(count.min(decoder.remaining()).min(MAX_RESERVED));
        while count > 0 {
            for _ in 0..count {
                self.item
                    .read(decoder, |source, decoder| add(&mut items, source, decoder))?
                    .ok_or_else(|| invalid("An Avro list holds a null"))?;
            }
            count = decoder.item_count()?;
        }
        Ok(items)
    }
}

pub fn fit_record(node: &Node) -> Fit<&[RecordField]> {
    match node {
        Node::Record(fields) => Ok(fields),
        node => unfit("a record", node),
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Wanted<'a> {
    pub names: &'a [&'a str],
    pub field_id: Option<i32>,
}

pub fn match_fields(written: &[RecordField], wanted: &[Wanted<'_>]) -> Vec<Option<usize>> {
    let mut matched = vec![None; written.len()];
    let mut missing = Vec::new();
    for (index, field) in wanted.iter().enumerate() {
        let named = field
            .names
            .iter()
            .find_map(|name| written.iter().position(|other| other.name == *name));
        match named {
            Some(position) => matched[position] = Some(index),
            None => missing.push((index, field)),
        }
    }
    for (index, field) in missing {
        let same_id = written.iter().zip(&matched).position(|(other, taken)| {
            taken.is_none() && field.field_id.is_some() && other.field_id == field.field_id
        });
        if let Some(position) = same_id {
            matched[position] = Some(index);
        }
    }
    matched
}

#[cfg(test)]
mod tests {
    use repark_iceberg_error::ErrorKind;

    use super::*;

    fn slot(text: &str) -> Slot<Integer> {
        let schema = WriterSchema::parse(text.as_bytes()).unwrap();
        Slot::build(&schema, schema.root(), Integer::fit)
    }

    fn read(slot: &Slot<Integer>, bytes: &[u8]) -> Result<Option<i64>> {
        slot.read(&mut Decoder::new(bytes), |source, decoder| {
            source.read(decoder)
        })
    }

    #[test]
    fn a_union_is_read_by_its_branch() {
        let null_first = slot(r#"["null","long"]"#);
        assert_eq!(read(&null_first, &[0]).unwrap(), None);
        assert_eq!(read(&null_first, &[2, 6]).unwrap(), Some(3));
        let null_last = slot(r#"["int","null"]"#);
        assert_eq!(read(&null_last, &[0, 6]).unwrap(), Some(3));
        assert_eq!(read(&null_last, &[2]).unwrap(), None);
        let wide = slot(r#"["string","null","long"]"#);
        assert_eq!(read(&wide, &[4, 6]).unwrap(), Some(3));
        assert_eq!(read(&wide, &[2]).unwrap(), None);
        for (slot, bytes) in [
            (&wide, &[0, 0][..]),
            (&wide, &[6]),
            (&wide, &[1]),
            (&null_first, &[4]),
            (&null_first, &[1]),
            (&null_first, &[]),
            (&null_first, &[2]),
        ] {
            let error = read(slot, bytes).err().unwrap();
            assert_eq!(error.kind(), ErrorKind::DataInvalid);
        }
    }

    #[test]
    fn names_win_over_field_ids_and_a_field_is_used_once() {
        let field = |name: &str, field_id| RecordField {
            name: name.to_string(),
            field_id,
            node: WriterSchema::parse(b"\"int\"").unwrap().root(),
        };
        let written = [
            field("b", Some(1)),
            field("renamed", Some(2)),
            field("extra", Some(9)),
            field("old", Some(4)),
        ];
        let names: [&[&str]; 5] = [&["a"], &["b"], &["c"], &["new", "old"], &["d"]];
        let wanted: Vec<Wanted<'_>> = names
            .into_iter()
            .zip([Some(1), Some(2), Some(2), None, None])
            .map(|(names, field_id)| Wanted { names, field_id })
            .collect();
        assert_eq!(match_fields(&written, &wanted), [
            Some(1),
            Some(2),
            None,
            Some(3)
        ]);
    }

    #[test]
    fn a_list_reads_all_its_blocks() {
        let schema = WriterSchema::parse(br#"{"type":"array","items":"int"}"#).unwrap();
        let list = List::fit(&schema, schema.node(schema.root()), Integer::fit).unwrap();
        let read = |bytes: &[u8]| {
            list.read(
                &mut Decoder::new(bytes),
                Vec::with_capacity,
                |items, source, decoder| {
                    items.push(source.read(decoder)?);
                    Ok(())
                },
            )
        };
        assert_eq!(read(&[4, 2, 4, 1, 2, 6, 0]).unwrap(), [1, 2, 3]);
        assert_eq!(read(&[0]).unwrap(), Vec::<i64>::new());
        assert!(read(&[0xfe, 0xff, 0xff, 0xff, 0xff, 0x7f, 2]).is_err());
        assert!(read(&[4, 2]).is_err());
    }
}
