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

use repark_avro::decode::Decoder;
use repark_avro::schema::{Node, NodeId, WriterSchema};
use repark_avro::source::{Binary, Fit, Integer, List, Slot, Wanted, fit_record, match_fields};
use repark_iceberg_error::Result;

use super::required;
use crate::spec::manifest::_serde::insert_bound;
use crate::spec::{Datum, Schema};

#[derive(Clone, Debug)]
enum Step<V> {
    Skip(NodeId),
    Key(Slot<Integer>),
    Value(Slot<V>),
}

#[derive(Clone, Debug)]
pub(super) struct Pair<V> {
    steps: Vec<Step<V>>,
}

impl<V> Pair<V> {
    fn fit(
        schema: &WriterSchema,
        node: &Node,
        ids: (i32, i32),
        mut fit_value: impl FnMut(&Node) -> Fit<V>,
    ) -> Fit<Self> {
        let written = fit_record(node)?;
        let matched = match_fields(written, &[
            Wanted {
                names: &["key"],
                field_id: Some(ids.0),
            },
            Wanted {
                names: &["value"],
                field_id: Some(ids.1),
            },
        ]);
        if !(matched.contains(&Some(0)) && matched.contains(&Some(1))) {
            return Err("A column statistic has no key or no value".to_string());
        }
        let steps = written
            .iter()
            .zip(matched)
            .map(|(field, position)| match position {
                Some(0) => Step::Key(Slot::build(schema, field.node, Integer::fit)),
                Some(_) => Step::Value(Slot::build(schema, field.node, &mut fit_value)),
                None => Step::Skip(field.node),
            })
            .collect();
        Ok(Self { steps })
    }

    #[inline]
    fn read<'a, T>(
        &self,
        schema: &WriterSchema,
        decoder: &mut Decoder<'a>,
        read_value: impl Fn(&V, &mut Decoder<'a>) -> Result<T>,
    ) -> Result<(i32, T)> {
        let mut key = None;
        let mut value = None;
        for step in &self.steps {
            match step {
                Step::Skip(node) => schema.skip(*node, decoder)?,
                Step::Key(slot) => key = slot.read(decoder, Integer::read_int)?,
                Step::Value(slot) => value = slot.read(decoder, &read_value)?,
            }
        }
        Ok((
            required(key, "the key of a column statistic")?,
            required(value, "the value of a column statistic")?,
        ))
    }
}

pub(super) type Counts = List<Pair<Integer>>;
pub(super) type Bounds = List<Pair<Binary>>;

pub(super) fn fit_counts(schema: &WriterSchema, node: &Node, ids: (i32, i32)) -> Fit<Counts> {
    List::fit(schema, node, |node| {
        Pair::fit(schema, node, ids, Integer::fit)
    })
}

pub(super) fn fit_bounds(schema: &WriterSchema, node: &Node, ids: (i32, i32)) -> Fit<Bounds> {
    List::fit(schema, node, |node| {
        Pair::fit(schema, node, ids, Binary::fit)
    })
}

pub(super) fn read_counts(
    counts: &Counts,
    schema: &WriterSchema,
    decoder: &mut Decoder<'_>,
) -> Result<HashMap<i32, u64>> {
    counts.read(decoder, HashMap::with_capacity, |counts, pair, decoder| {
        let (key, value) = pair.read(schema, decoder, Integer::read)?;
        if let Ok(value) = u64::try_from(value) {
            counts.insert(key, value);
        }
        Ok(())
    })
}

pub(super) fn read_bounds(
    bounds: &Bounds,
    schema: &WriterSchema,
    table_schema: &Schema,
    decoder: &mut Decoder<'_>,
) -> Result<HashMap<i32, Datum>> {
    bounds.read(decoder, HashMap::with_capacity, |bounds, pair, decoder| {
        let (key, value) = pair.read(schema, decoder, Binary::read)?;
        insert_bound(bounds, key, value, table_schema)
    })
}
