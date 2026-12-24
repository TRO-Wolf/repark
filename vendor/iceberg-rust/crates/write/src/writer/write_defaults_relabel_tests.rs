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

use std::sync::Arc;

use arrow_array::builder::StringBuilder;
use arrow_array::{
    Array, ArrayRef, Int32Array, Int64Array, ListArray, MapArray, RecordBatch, StructArray,
    make_array,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{DataType, Field, Fields, Schema as ArrowSchema};
use repark_iceberg_error::ErrorKind;
use repark_iceberg_format::arrow::schema_to_arrow_schema;
use repark_iceberg_format::spec::Schema;

use crate::writer::write_defaults::apply_write_defaults;

struct Lcg(u64);

impl Lcg {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % n
    }

    fn validity(&mut self, rows: usize, nulls_in_100: u64) -> Option<NullBuffer> {
        let bits: Vec<bool> = (0..rows).map(|_| self.below(100) >= nulls_in_100).collect();
        let buffer = NullBuffer::from(bits);
        (buffer.null_count() > 0).then_some(buffer)
    }

    fn lengths(&mut self, validity: &Option<NullBuffer>, rows: usize, hidden: bool) -> Vec<usize> {
        (0..rows)
            .map(|row| {
                let null = validity.as_ref().is_some_and(|v| v.is_null(row));
                if null && !hidden {
                    0
                } else {
                    self.below(5) as usize
                }
            })
            .collect()
    }

    fn words(&mut self, values: usize, null_slot: impl Fn(usize) -> bool) -> ArrayRef {
        let mut builder = StringBuilder::new();
        for slot in 0..values {
            if null_slot(slot) {
                builder.append_null();
            } else {
                let len = 1 + self.below(12) as usize;
                let text: String = (0..len)
                    .map(|_| char::from(b'a' + self.below(26) as u8))
                    .collect();
                builder.append_value(text);
            }
        }
        Arc::new(builder.finish())
    }
}

fn schema(words_element_required: bool, pairs_element_required: bool) -> Schema {
    serde_json::from_str(&format!(
        r#"{{"type":"struct","schema-id":0,"fields":[
            {{"id":1,"name":"id","required":true,"type":"int"}},
            {{"id":2,"name":"words","required":false,"type":{{"type":"list","element-id":3,"element":"string","element-required":{words_element_required}}}}},
            {{"id":4,"name":"pairs","required":false,"type":{{"type":"list","element-id":5,"element-required":{pairs_element_required},"element":{{"type":"struct","fields":[{{"id":6,"name":"a","required":true,"type":"int"}},{{"id":7,"name":"b","required":false,"type":"string"}}]}}}}}},
            {{"id":8,"name":"props","required":false,"type":{{"type":"map","key-id":9,"key":"string","value-id":10,"value-required":false,"value":"long"}}}}
        ]}}"#
    ))
    .expect("relabel schema")
}

fn list_of(lengths: Vec<usize>, values: ArrayRef, validity: Option<NullBuffer>) -> ArrayRef {
    let element = Arc::new(Field::new("element", values.data_type().clone(), true));
    Arc::new(ListArray::new(
        element,
        OffsetBuffer::from_lengths(lengths),
        values,
        validity,
    ))
}

fn hidden_slots(lengths: &[usize], validity: &Option<NullBuffer>) -> Vec<bool> {
    lengths
        .iter()
        .enumerate()
        .flat_map(|(row, len)| {
            let null = validity.as_ref().is_some_and(|v| v.is_null(row));
            std::iter::repeat_n(null, *len)
        })
        .collect()
}

fn generated_batch(rng: &mut Lcg, rows: usize, hidden: bool) -> RecordBatch {
    let words_valid = rng.validity(rows, 15);
    let words_lengths = rng.lengths(&words_valid, rows, hidden);
    let words_hidden = hidden_slots(&words_lengths, &words_valid);
    let words_values = rng.words(words_hidden.len(), |slot| hidden && words_hidden[slot]);
    let words = list_of(words_lengths, words_values, words_valid);

    let pairs_valid = rng.validity(rows, 15);
    let pairs_lengths = rng.lengths(&pairs_valid, rows, false);
    let entries: usize = pairs_lengths.iter().sum();
    let entry_valid = rng.validity(entries, 20);
    let a_nulls = entry_valid.clone();
    let a: ArrayRef = Arc::new(Int32Array::new(
        (0..entries).map(|_| rng.below(1000) as i32).collect(),
        a_nulls,
    ));
    let b = rng.words(entries, |slot| slot % 7 == 3);
    let pair_fields = Fields::from(vec![
        Field::new("a", DataType::Int32, true),
        Field::new("b", DataType::Utf8, true),
    ]);
    let pair_values: ArrayRef = Arc::new(StructArray::new(pair_fields, vec![a, b], entry_valid));
    let pairs = list_of(pairs_lengths, pair_values, pairs_valid);

    let props_valid = rng.validity(rows, 15);
    let props_lengths = rng.lengths(&props_valid, rows, false);
    let props_entries: usize = props_lengths.iter().sum();
    let keys = rng.words(props_entries, |_| false);
    let values: ArrayRef = Arc::new(Int64Array::new(
        (0..props_entries).map(|_| rng.below(1 << 20) as i64).collect(),
        rng.validity(props_entries, 10),
    ));
    let entry_fields = Fields::from(vec![
        Field::new("key", DataType::Utf8, false),
        Field::new("value", DataType::Int64, true),
    ]);
    let props: ArrayRef = Arc::new(MapArray::new(
        Arc::new(Field::new(
            "key_value",
            DataType::Struct(entry_fields.clone()),
            false,
        )),
        OffsetBuffer::from_lengths(props_lengths),
        StructArray::new(entry_fields, vec![keys, values], None),
        props_valid,
        false,
    ));

    let ids: ArrayRef = Arc::new(Int32Array::from_iter_values(0..rows as i32));
    let schema = ArrowSchema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("words", words.data_type().clone(), true),
        Field::new("pairs", pairs.data_type().clone(), true),
        Field::new("props", props.data_type().clone(), true),
    ]);
    RecordBatch::try_new(Arc::new(schema), vec![ids, words, pairs, props]).expect("batch")
}

fn shares_buffers(left: &ArrayRef, right: &ArrayRef) -> bool {
    let (left, right) = (left.to_data(), right.to_data());
    left.len() == right.len()
        && left.offset() == right.offset()
        && left.buffers().len() == right.buffers().len()
        && left
            .buffers()
            .iter()
            .zip(right.buffers())
            .all(|(l, r)| l.as_ptr() == r.as_ptr())
        && left.nulls().map(|n| n.buffer().as_ptr()) == right.nulls().map(|n| n.buffer().as_ptr())
        && left.child_data().len() == right.child_data().len()
        && left
            .child_data()
            .iter()
            .zip(right.child_data())
            .all(|(l, r)| shares_buffers(&make_array(l.clone()), &make_array(r.clone())))
}

fn sliced(rng: &mut Lcg, batch: RecordBatch) -> RecordBatch {
    let offset = rng.below(batch.num_rows() as u64 / 4 + 1) as usize;
    let len = batch.num_rows() - offset - rng.below((batch.num_rows() - offset) as u64 / 4 + 1) as usize;
    batch.slice(offset, len)
}

#[test]
fn generated_nested_columns_are_relabelled_over_their_own_buffers() {
    let schema = schema(false, false);
    let target = schema_to_arrow_schema(&schema).expect("arrow schema");
    let rng = &mut Lcg(17);
    for _ in 0..64 {
        let rows = 1 + rng.below(300) as usize;
        let full = generated_batch(rng, rows, true);
        let batch = sliced(rng, full);
        let filled = apply_write_defaults(&schema, &Arc::new(target.clone()), &batch)
            .expect("relabelled batch");
        for (index, field) in target.fields().iter().enumerate() {
            let column = filled.column(index);
            assert_eq!(column.data_type(), field.data_type());
            assert!(shares_buffers(batch.column(index), column), "{}", field.name());
            column.to_data().validate_full().expect("arrow-valid column");
        }
    }
}

#[test]
fn nulls_hidden_under_a_required_element_are_dropped_and_the_rows_kept() {
    let schema = schema(true, false);
    let target = schema_to_arrow_schema(&schema).expect("arrow schema");
    let rng = &mut Lcg(29);
    let mut dropped = 0;
    for _ in 0..64 {
        let rows = 1 + rng.below(300) as usize;
        let full = generated_batch(rng, rows, true);
        let batch = sliced(rng, full);
        let filled = apply_write_defaults(&schema, &Arc::new(target.clone()), &batch)
            .expect("hidden nulls are accepted");
        let before = batch
            .column(1)
            .as_any()
            .downcast_ref::<ListArray>()
            .expect("words");
        let after = filled
            .column(1)
            .as_any()
            .downcast_ref::<ListArray>()
            .expect("words");
        assert_eq!(after.data_type(), target.field(1).data_type());
        after.to_data().validate_full().expect("arrow-valid words");
        assert_eq!(after.values().null_count(), 0);
        if before.values().null_count() > 0 {
            dropped += 1;
        }
        assert_eq!(after.len(), before.len());
        for row in 0..before.len() {
            assert_eq!(after.is_null(row), before.is_null(row));
            if before.is_valid(row) {
                assert_eq!(after.value(row).as_ref(), before.value(row).as_ref());
            }
        }
    }
    assert!(dropped > 0);
}

#[test]
fn a_hidden_entry_that_breaks_a_required_field_is_still_refused() {
    let schema = schema(false, true);
    let target = schema_to_arrow_schema(&schema).expect("arrow schema");
    let pair_fields = Fields::from(vec![
        Field::new("a", DataType::Int32, true),
        Field::new("b", DataType::Utf8, true),
    ]);
    let pair_values: ArrayRef = Arc::new(StructArray::new(
        pair_fields,
        vec![
            Arc::new(Int32Array::from(vec![None, None, Some(1)])),
            Arc::new(arrow_array::StringArray::from(vec![
                Some("x"),
                Some("y"),
                Some("z"),
            ])),
        ],
        Some(NullBuffer::from(vec![false, true, true])),
    ));
    let pairs = list_of(
        vec![2, 1],
        pair_values,
        Some(NullBuffer::from(vec![false, true])),
    );
    let batch = RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("pairs", pairs.data_type().clone(), true),
        ])),
        vec![Arc::new(Int32Array::from(vec![1, 2])), pairs],
    )
    .expect("batch");
    let error = apply_write_defaults(&schema, &Arc::new(target), &batch)
        .expect_err("a null required field inside a hidden entry is refused");
    assert_eq!(error.kind(), ErrorKind::DataInvalid);
}
