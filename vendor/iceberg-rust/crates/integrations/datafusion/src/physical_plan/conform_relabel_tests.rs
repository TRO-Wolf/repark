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
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, FixedSizeListArray, Int32Array, LargeListArray, ListArray, MapArray,
    RecordBatch, StringBuilder, StructArray, make_array,
};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields, Schema as ArrowSchema};
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;

use super::conform::{strip_nested_metadata_from_record_batch, strip_nested_metadata_from_schema};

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

    fn lengths(&mut self, rows: usize) -> Vec<usize> {
        (0..rows).map(|_| self.below(5) as usize).collect()
    }

    fn ints(&mut self, values: usize) -> ArrayRef {
        let validity = self.validity(values, 10);
        Arc::new(Int32Array::new(
            (0..values).map(|_| self.below(1000) as i32).collect(),
            validity,
        ))
    }

    fn words(&mut self, values: usize) -> ArrayRef {
        let mut builder = StringBuilder::new();
        for _ in 0..values {
            if self.below(10) == 0 {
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

fn field(name: &str, data_type: DataType, nullable: bool, id: i32) -> FieldRef {
    Arc::new(Field::new(name, data_type, nullable).with_metadata(HashMap::from([(
        PARQUET_FIELD_ID_META_KEY.to_string(),
        id.to_string(),
    )])))
}

fn generated_batch(rng: &mut Lcg, rows: usize) -> RecordBatch {
    let words_lengths = rng.lengths(rows);
    let words_values = rng.words(words_lengths.iter().sum());
    let words: ArrayRef = Arc::new(ListArray::new(
        field("element", DataType::Utf8, true, 3),
        OffsetBuffer::from_lengths(words_lengths),
        words_values,
        rng.validity(rows, 15),
    ));

    let counts_lengths = rng.lengths(rows);
    let counts_values = rng.ints(counts_lengths.iter().sum());
    let counts: ArrayRef = Arc::new(LargeListArray::new(
        field("element", DataType::Int32, true, 5),
        OffsetBuffer::from_lengths(counts_lengths),
        counts_values,
        rng.validity(rows, 15),
    ));

    let pair_fields = Fields::from(vec![
        field("a", DataType::Int32, true, 8),
        field("b", DataType::Utf8, true, 9),
    ]);
    let pairs_lengths = rng.lengths(rows);
    let entries: usize = pairs_lengths.iter().sum();
    let pair_columns = vec![rng.ints(entries), rng.words(entries)];
    let pair_values: ArrayRef = Arc::new(StructArray::new(
        pair_fields.clone(),
        pair_columns,
        rng.validity(entries, 10),
    ));
    let pairs: ArrayRef = Arc::new(ListArray::new(
        field("element", DataType::Struct(pair_fields), true, 7),
        OffsetBuffer::from_lengths(pairs_lengths),
        pair_values,
        rng.validity(rows, 15),
    ));

    let entry_fields = Fields::from(vec![
        field("key", DataType::Utf8, false, 11),
        field("value", DataType::Int32, true, 12),
    ]);
    let props_lengths = rng.lengths(rows);
    let props_entries: usize = props_lengths.iter().sum();
    let mut keys = StringBuilder::new();
    for slot in 0..props_entries {
        keys.append_value(format!("k{slot}"));
    }
    let props: ArrayRef = Arc::new(MapArray::new(
        Arc::new(Field::new(
            "key_value",
            DataType::Struct(entry_fields.clone()),
            false,
        )),
        OffsetBuffer::from_lengths(props_lengths),
        StructArray::new(
            entry_fields,
            vec![Arc::new(keys.finish()), rng.ints(props_entries)],
            None,
        ),
        rng.validity(rows, 15),
        false,
    ));

    let triple_values = rng.ints(rows * 3);
    let triples: ArrayRef = Arc::new(FixedSizeListArray::new(
        field("element", DataType::Int32, true, 14),
        3,
        triple_values,
        rng.validity(rows, 15),
    ));

    let info_fields = Fields::from(vec![
        field("tags", words.data_type().clone(), true, 16),
        field("n", DataType::Int32, true, 17),
    ]);
    let info_tags_lengths = rng.lengths(rows);
    let info_tags_values = rng.words(info_tags_lengths.iter().sum());
    let info_tags: ArrayRef = Arc::new(ListArray::new(
        field("element", DataType::Utf8, true, 3),
        OffsetBuffer::from_lengths(info_tags_lengths),
        info_tags_values,
        rng.validity(rows, 15),
    ));
    let info: ArrayRef = Arc::new(StructArray::new(
        info_fields,
        vec![info_tags, rng.ints(rows)],
        rng.validity(rows, 15),
    ));

    let columns = vec![words, counts, pairs, props, triples, info];
    let fields: Vec<Field> = ["words", "counts", "pairs", "props", "triples", "info"]
        .iter()
        .zip(&columns)
        .enumerate()
        .map(|(index, (name, column))| {
            Field::new(*name, column.data_type().clone(), true).with_metadata(HashMap::from([(
                PARQUET_FIELD_ID_META_KEY.to_string(),
                (index + 1).to_string(),
            )]))
        })
        .collect();
    RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns).expect("batch")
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

#[test]
fn stripped_nested_columns_keep_their_buffers_and_stay_valid() {
    let rng = &mut Lcg(41);
    for _ in 0..64 {
        let rows = 1 + rng.below(300) as usize;
        let full = generated_batch(rng, rows);
        let offset = rng.below(rows as u64 / 4 + 1) as usize;
        let batch = full.slice(offset, rows - offset);
        let expected = strip_nested_metadata_from_schema(&batch.schema());
        let stripped =
            strip_nested_metadata_from_record_batch(batch.clone()).expect("stripped batch");
        assert_eq!(stripped.schema().as_ref(), &expected);
        for (index, field) in expected.fields().iter().enumerate() {
            let column = stripped.column(index);
            assert_ne!(column.data_type(), batch.column(index).data_type());
            assert_eq!(column.data_type(), field.data_type());
            assert!(shares_buffers(batch.column(index), column), "{}", field.name());
            column.to_data().validate_full().expect("arrow-valid column");
        }
    }
}
