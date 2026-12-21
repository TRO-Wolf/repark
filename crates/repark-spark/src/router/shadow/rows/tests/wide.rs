use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, Float64Array, Int32Array, Int64Array, Int64Builder, ListArray, MapBuilder,
    RecordBatch, StringArray, StringBuilder, StructArray,
};
use datafusion::arrow::buffer::OffsetBuffer;
use datafusion::arrow::datatypes::{Field, Int32Type};

use super::{DIFFER, EQUAL, cells, differs, judge_rows, same};

type Line = (i64, &'static str, f64);
type Entries = [(&'static str, i64); 3];

const FIRST: [Line; 2] = [(1, "a", 1.5), (2, "b", 2.5)];
const SECOND: [Line; 2] = [(3, "c", 3.5), (4, "d", 4.5)];
const MAP: Entries = [("a", 1), ("b", 2), ("c", 3)];

fn wide(lines: &[Line]) -> RecordBatch {
    let columns: [(&str, ArrayRef); 3] = [
        (
            "a",
            Arc::new(Int64Array::from_iter_values(
                lines.iter().map(|line| line.0),
            )),
        ),
        (
            "b",
            Arc::new(StringArray::from_iter_values(
                lines.iter().map(|line| line.1),
            )),
        ),
        (
            "c",
            Arc::new(Float64Array::from_iter_values(
                lines.iter().map(|line| line.2),
            )),
        ),
    ];
    RecordBatch::try_from_iter(columns).expect("a batch of three columns")
}

fn batches(parts: &[&[Line]]) -> Vec<RecordBatch> {
    parts.iter().map(|part| wide(part)).collect()
}

fn verdict(old: &[RecordBatch], new: &[RecordBatch], ordered: bool) -> String {
    let widths = (old[0].num_columns(), new[0].num_columns());
    let found = judge_rows(
        cells::cells(old).expect("old cells"),
        cells::cells(new).expect("new cells"),
        widths,
        ordered,
    );
    format!("{} {}", found.outcome, found.reason)
}

fn both_ways(old: &[RecordBatch], new: &[RecordBatch], said: &str) {
    for ordered in [false, true] {
        assert_eq!(verdict(old, new, ordered), said, "ordered {ordered}");
    }
}

fn held() -> Vec<RecordBatch> {
    batches(&[&FIRST, &SECOND])
}

fn record(lines: &[Line]) -> ArrayRef {
    Arc::new(StructArray::from(wide(lines)))
}

fn records_in_a_list(lines: &[Line]) -> ArrayRef {
    let values = StructArray::from(wide(lines));
    let field = Arc::new(Field::new_list_field(values.data_type().clone(), true));
    Arc::new(ListArray::new(
        field,
        OffsetBuffer::from_lengths([lines.len()]),
        Arc::new(values),
        None,
    ))
}

fn lists(rows: &[[i32; 3]]) -> ArrayRef {
    Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(
        rows.iter().map(|row| Some(row.map(Some))),
    ))
}

fn lists_of_two(rows: &[[i32; 2]]) -> ArrayRef {
    Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(
        rows.iter().map(|row| Some(row.map(Some))),
    ))
}

fn entries(rows: &[Entries]) -> ArrayRef {
    let mut builder = MapBuilder::new(None, StringBuilder::new(), Int64Builder::new());
    for row in rows {
        for (key, value) in row {
            builder.keys().append_value(key);
            builder.values().append_value(*value);
        }
        builder.append(true).expect("a map");
    }
    Arc::new(builder.finish())
}

#[test]
fn the_fixture_holds_three_columns_in_two_batches_and_equals_itself() {
    let old = held();
    assert_eq!(old.len(), 2);
    assert!(
        old.iter()
            .all(|batch| batch.num_columns() == 3 && batch.num_rows() == 2)
    );
    both_ways(&old, &held(), &format!("{EQUAL} -"));
}

#[test]
fn a_difference_only_in_column_two_differs() {
    let new = batches(&[&[(1, "a", 1.5), (2, "x", 2.5)], &SECOND]);
    both_ways(&held(), &new, &format!("{DIFFER} value text"));
}

#[test]
fn a_difference_only_in_the_last_column_differs() {
    let new = batches(&[&[(1, "a", 1.5), (2, "b", 9.5)], &SECOND]);
    both_ways(
        &held(),
        &new,
        &format!("{DIFFER} value float beyond tolerance"),
    );
}

#[test]
fn a_difference_only_in_the_second_batch_differs() {
    let new = batches(&[&FIRST, &[(3, "c", 3.5), (4, "d", 9.5)]]);
    both_ways(
        &held(),
        &new,
        &format!("{DIFFER} value float beyond tolerance"),
    );
}

#[test]
fn a_difference_only_in_the_first_row_of_the_second_batch_differs() {
    let new = batches(&[&FIRST, &[(3, "z", 3.5), (4, "d", 4.5)]]);
    both_ways(&held(), &new, &format!("{DIFFER} value text"));
}

#[test]
fn the_same_rows_cut_into_other_batches_are_equal() {
    let all = [FIRST[0], FIRST[1], SECOND[0], SECOND[1]];
    for new in [
        batches(&[&all]),
        batches(&[&all[..1], &all[1..3], &all[3..]]),
    ] {
        both_ways(&held(), &new, &format!("{EQUAL} -"));
        both_ways(&new, &held(), &format!("{EQUAL} -"));
    }
}

#[test]
fn rows_in_another_order_across_batches_are_equal_unless_the_old_plan_is_sorted() {
    let new = batches(&[&[SECOND[1], FIRST[0]], &[SECOND[0], FIRST[1]]]);
    assert_eq!(verdict(&held(), &new, false), format!("{EQUAL} -"));
    assert_eq!(verdict(&held(), &new, true), format!("{DIFFER} order only"));
}

#[test]
fn rows_that_tie_on_every_column_but_one_sort_by_that_one() {
    for pair in [
        [(1, "a", 1.5), (2, "a", 1.5)],
        [(1, "a", 1.5), (1, "b", 1.5)],
        [(1, "a", 1.5), (1, "a", 2.5)],
    ] {
        let old = batches(&[&pair[..1], &pair[1..]]);
        let new = batches(&[&pair[1..], &pair[..1]]);
        assert_eq!(verdict(&old, &new, false), format!("{EQUAL} -"), "{pair:?}");
        assert_eq!(
            verdict(&old, &new, true),
            format!("{DIFFER} order only"),
            "{pair:?}"
        );
    }
}

#[test]
fn a_struct_of_three_fields_differs_in_any_one_field() {
    let old = [(1, "a", 1.5)];
    for (new, said) in [
        ((9, "a", 1.5), "value nested number"),
        ((1, "x", 1.5), "value nested text"),
        ((1, "a", 9.5), "value nested float beyond tolerance"),
    ] {
        differs(record(&old), record(&[new]), said);
    }
    same(record(&old), record(&old));
}

#[test]
fn a_struct_of_three_fields_inside_a_list_differs_in_any_one_field() {
    let old = [(1, "a", 1.5), (2, "b", 2.5)];
    for (new, said) in [
        ([(1, "a", 1.5), (9, "b", 2.5)], "value nested number"),
        ([(1, "a", 1.5), (2, "x", 2.5)], "value nested text"),
        (
            [(1, "a", 1.5), (2, "b", 9.5)],
            "value nested float beyond tolerance",
        ),
    ] {
        differs(records_in_a_list(&old), records_in_a_list(&new), said);
    }
    same(records_in_a_list(&old), records_in_a_list(&old));
}

#[test]
fn structs_in_another_order_are_equal_whichever_field_tells_them_apart() {
    for pair in [
        [(1, "a", 1.5), (2, "a", 1.5)],
        [(1, "a", 1.5), (1, "b", 1.5)],
        [(1, "a", 1.5), (1, "a", 2.5)],
    ] {
        same(record(&pair), record(&[pair[1], pair[0]]));
    }
}

#[test]
fn a_list_of_three_differs_in_any_one_element() {
    for new in [[9, 2, 3], [1, 9, 3], [1, 2, 9]] {
        differs(lists(&[[1, 2, 3]]), lists(&[new]), "value nested number");
    }
    same(lists(&[[1, 2, 3]]), lists(&[[1, 2, 3]]));
}

#[test]
fn lists_in_another_order_are_equal_whichever_element_tells_them_apart() {
    for other in [[9, 2, 3], [1, 9, 3], [1, 2, 9]] {
        same(lists(&[[1, 2, 3], other]), lists(&[other, [1, 2, 3]]));
    }
}

#[test]
fn a_map_of_three_entries_differs_in_any_one_key_or_value() {
    for (new, said) in [
        ([("a", 9), ("b", 2), ("c", 3)], "value nested number"),
        ([("a", 1), ("b", 9), ("c", 3)], "value nested number"),
        ([("a", 1), ("b", 2), ("c", 9)], "value nested number"),
        ([("x", 1), ("b", 2), ("c", 3)], "value nested text"),
        ([("a", 1), ("x", 2), ("c", 3)], "value nested text"),
        ([("a", 1), ("b", 2), ("x", 3)], "value nested text"),
    ] {
        differs(entries(&[MAP]), entries(&[new]), said);
    }
    same(entries(&[MAP]), entries(&[MAP]));
}

#[test]
fn maps_in_another_order_are_equal_whichever_entry_tells_them_apart() {
    for other in [
        [("a", 9), ("b", 2), ("c", 3)],
        [("a", 1), ("b", 9), ("c", 3)],
        [("a", 1), ("b", 2), ("c", 9)],
    ] {
        same(entries(&[MAP, other]), entries(&[other, MAP]));
    }
}

#[test]
fn a_list_row_holds_only_its_own_elements() {
    let values: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3, 4]));
    let field = Arc::new(Field::new_list_field(values.data_type().clone(), true));
    let split = |lengths: [usize; 2]| -> ArrayRef {
        Arc::new(ListArray::new(
            Arc::clone(&field),
            OffsetBuffer::from_lengths(lengths),
            Arc::clone(&values),
            None,
        ))
    };
    same(split([2, 2]), lists_of_two(&[[1, 2], [3, 4]]));
    differs(split([1, 3]), split([2, 2]), "value nested length");
}
