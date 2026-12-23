use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, Float64Builder, ListBuilder, MapBuilder, StringBuilder};

use super::{EQUAL, differs, judged, same};

fn maps(rows: Vec<Vec<(&str, f64)>>) -> ArrayRef {
    let mut builder = MapBuilder::new(None, StringBuilder::new(), Float64Builder::new());
    for row in rows {
        for (key, value) in row {
            builder.keys().append_value(key);
            builder.values().append_value(value);
        }
        builder.append(true).expect("a map");
    }
    Arc::new(builder.finish())
}

fn signed_key(key: f64) -> ArrayRef {
    let mut builder = MapBuilder::new(None, Float64Builder::new(), StringBuilder::new());
    builder.keys().append_value(key);
    builder.values().append_value("v");
    builder.append(true).expect("a map");
    Arc::new(builder.finish())
}

fn listed_map(key: &str) -> ArrayRef {
    let mut builder = ListBuilder::new(MapBuilder::new(
        None,
        StringBuilder::new(),
        Float64Builder::new(),
    ));
    builder.values().keys().append_value(key);
    builder.values().values().append_value(1.0);
    builder.values().append(true).expect("a map");
    builder.append(true);
    Arc::new(builder.finish())
}

#[test]
fn map_keys_that_differ_with_equal_values_differ() {
    same(maps(vec![vec![("a", 1.0)]]), maps(vec![vec![("a", 1.0)]]));
    differs(
        maps(vec![vec![("a", 1.0)]]),
        maps(vec![vec![("b", 1.0)]]),
        "value nested text",
    );
}

#[test]
fn a_map_key_nested_in_a_list_is_compared() {
    same(listed_map("a"), listed_map("a"));
    differs(listed_map("a"), listed_map("b"), "value nested text");
}

#[test]
fn a_map_keys_zero_sign_is_compared() {
    same(signed_key(-0.0), signed_key(-0.0));
    same(signed_key(0.0), signed_key(0.0));
    differs(
        signed_key(-0.0),
        signed_key(0.0),
        "value nested float zero sign",
    );
}

#[test]
fn a_map_with_another_entry_count_differs() {
    differs(
        maps(vec![vec![("a", 1.0)]]),
        maps(vec![vec![("a", 1.0), ("b", 2.0)]]),
        "value nested length",
    );
}

#[test]
fn maps_in_another_order_are_equal_by_key_then_value_then_length() {
    for (old, new) in [
        (
            vec![vec![("b", 1.0)], vec![("a", 1.0)]],
            vec![vec![("a", 1.0)], vec![("b", 1.0)]],
        ),
        (
            vec![vec![("k", 2.0)], vec![("k", 1.0)]],
            vec![vec![("k", 1.0)], vec![("k", 2.0)]],
        ),
        (
            vec![vec![("k", 1.0), ("j", 2.0)], vec![("k", 1.0)]],
            vec![vec![("k", 1.0)], vec![("k", 1.0), ("j", 2.0)]],
        ),
    ] {
        assert_eq!(judged(maps(old), maps(new), false), format!("{EQUAL} -"));
    }
}
